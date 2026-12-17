#!/usr/bin/env python3
"""Hold one SSE stream against the ORBIT public demo and optionally trigger one burst.

Measures stream duration, bytes, events, heartbeat cadence, hub counters, process
memory/CPU, and burst responses. Writes a JSON result for later review.
"""
import collections
import datetime
import json
import os
import pathlib
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = os.environ.get("ORBIT_BASE_URL", "https://orbit-demo-83cu.onrender.com").rstrip("/")
DURATION = float(os.environ.get("DURATION_SECONDS", "920"))
DO_BURST = os.environ.get("DO_BURST", "true").lower() in ("1", "true", "yes", "on")
BURST_AT = float(os.environ.get("BURST_AT_SECONDS", "30"))
RESULT_PATH = pathlib.Path(
    os.environ.get("RESULT_PATH", f"results/sse-{os.environ.get('GITHUB_RUN_ID', 'local')}.json")
)


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc)


def get_json(path, timeout=30):
    started = time.monotonic()
    req = urllib.request.Request(BASE + path, headers={"User-Agent": "orbit-spike-runner"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return {
                "status": resp.status,
                "ms": round((time.monotonic() - started) * 1000, 1),
                "body": json.loads(raw) if raw else None,
            }
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = raw.decode("utf-8", "replace")[:1000]
        return {
            "status": exc.code,
            "ms": round((time.monotonic() - started) * 1000, 1),
            "body": body,
        }
    except Exception as exc:
        return {"error": repr(exc), "ms": round((time.monotonic() - started) * 1000, 1)}


def post(path, timeout=20):
    started = time.monotonic()
    req = urllib.request.Request(
        BASE + path,
        data=b"",
        method="POST",
        headers={"User-Agent": "orbit-spike-runner"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return {
                "status": resp.status,
                "ms": round((time.monotonic() - started) * 1000, 1),
                "retry_after": resp.headers.get("Retry-After"),
                "body": json.loads(raw) if raw else None,
            }
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = raw.decode("utf-8", "replace")[:1000]
        return {
            "status": exc.code,
            "ms": round((time.monotonic() - started) * 1000, 1),
            "retry_after": exc.headers.get("Retry-After"),
            "body": body,
        }
    except Exception as exc:
        return {"error": repr(exc), "ms": round((time.monotonic() - started) * 1000, 1)}


class SSEStream(threading.Thread):
    def __init__(self, url, duration):
        super().__init__(daemon=True)
        self.url = url
        self.duration = duration
        self.connected = threading.Event()
        self.stop_flag = threading.Event()
        self.lock = threading.Lock()
        self.resp = None
        self.status = None
        self.headers = {}
        self.connect_error = None
        self.stream_error = None
        self.start_wall = None
        self.first_event_wall = None
        self.end_wall = None
        self.bytes_total = 0
        self.counts = collections.Counter()
        self.heartbeats = []
        self.hello = None
        self.bucket_seconds = 1 if duration <= 1800 else 60
        self.buckets = collections.Counter()
        self.first_data = None
        self.last_data = None

    def close_stream(self):
        self.stop_flag.set()
        resp = self.resp
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass

    def run(self):
        self.start_wall = time.time()
        req = urllib.request.Request(
            self.url,
            headers={
                "Accept": "text/event-stream",
                "Cache-Control": "no-cache",
                "User-Agent": "orbit-spike-runner",
            },
        )
        try:
            resp = urllib.request.urlopen(req, timeout=60)
            self.resp = resp
            self.status = resp.status
            self.headers = {k.lower(): v for k, v in resp.headers.items()}
            self.connected.set()
            event = None
            data_lines = []
            while not self.stop_flag.is_set():
                raw = resp.readline()
                if not raw:
                    if not self.stop_flag.is_set():
                        self.stream_error = "eof before requested duration"
                    break
                now = time.time()
                with self.lock:
                    self.bytes_total += len(raw)
                    if self.first_data is None:
                        self.first_data = now
                    self.last_data = now
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line == "":
                    if event is not None or data_lines:
                        kind = event or "message"
                        with self.lock:
                            self.counts[kind] += 1
                            rel = max(0.0, now - self.start_wall)
                            self.buckets[int(rel // self.bucket_seconds)] += 1
                            if kind == "heartbeat":
                                self.heartbeats.append(now)
                            if kind == "hello":
                                try:
                                    self.hello = json.loads("\n".join(data_lines))
                                except Exception:
                                    self.hello = "\n".join(data_lines)
                        if self.first_event_wall is None:
                            self.first_event_wall = now
                    event = None
                    data_lines = []
                elif line.startswith(":"):
                    continue
                elif line.startswith("event:"):
                    event = line[len("event:"):].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[len("data:"):].lstrip())
        except Exception as exc:
            if not self.stop_flag.is_set():
                self.stream_error = repr(exc)
            elif self.connect_error is None and self.status is None:
                self.connect_error = repr(exc)
        finally:
            self.end_wall = time.time()
            self.connected.set()


def compact_info(body):
    if not isinstance(body, dict):
        return body
    return {
        "heartbeats": body.get("heartbeats"),
        "hub": body.get("hub"),
        "commit": body.get("commit"),
    }


def compact_stats(body):
    if not isinstance(body, dict):
        return body
    return {
        "rss_mb": round(body.get("rss_bytes", 0) / (1024 * 1024), 2),
        "cpu_seconds": body.get("cpu_seconds"),
        "goroutines": body.get("goroutines"),
        "heap_alloc_mb": round(body.get("heap_alloc_bytes", 0) / (1024 * 1024), 2),
        "uptime_seconds": body.get("uptime_seconds"),
    }


def sample(samples, t0, label=""):
    elapsed = round(time.monotonic() - t0, 2)
    info = get_json("/demo/info")
    stats = get_json("/demo/stats")
    entry = {
        "elapsed_s": elapsed,
        "label": label,
        "at": utc_now().isoformat().replace("+00:00", "Z"),
        "info": compact_info(info.get("body")),
        "info_status": info.get("status", info.get("error")),
        "stats": compact_stats(stats.get("body")),
        "stats_status": stats.get("status", stats.get("error")),
    }
    samples.append(entry)
    return entry


def sleep_until(t0, target_elapsed):
    while True:
        remaining = (t0 + target_elapsed) - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 1.0))


def main():
    result = {
        "base_url": BASE,
        "duration_requested_s": DURATION,
        "do_burst": DO_BURST,
        "burst_at_s": BURST_AT if DO_BURST else None,
        "run_id": os.environ.get("GITHUB_RUN_ID", "local"),
        "started_at": utc_now().isoformat().replace("+00:00", "Z"),
    }
    reader = SSEStream(BASE + "/demo/events", DURATION)
    reader.start()
    t0 = time.monotonic()
    if not reader.connected.wait(timeout=30):
        result["connect_error"] = "timed out waiting for SSE response headers"
    else:
        result["connect_ms"] = round((time.monotonic() - t0) * 1000, 1)
        result["sse_status"] = reader.status
        result["sse_headers"] = {
            k: reader.headers.get(k)
            for k in ("content-type", "cache-control", "x-accel-buffering")
        }
        result["connect_error"] = reader.connect_error or reader.stream_error
    if reader.status != 200:
        reader.close_stream()
        reader.join(timeout=5)
        result["finished_at"] = utc_now().isoformat().replace("+00:00", "Z")
        result["stream_error"] = reader.stream_error
        write_result(result)
        return 1

    samples = []
    result["samples"] = samples
    result["burst"] = []
    stream_t0 = t0

    if DO_BURST:
        sleep_until(stream_t0, BURST_AT)
        sample(samples, stream_t0, "before_burst")
        first = post("/demo/burst")
        result["burst"].append({"attempt": 1, "elapsed_s": round(time.monotonic() - stream_t0, 2), **first})
        sleep_until(stream_t0, BURST_AT + 2)
        second = post("/demo/burst")
        result["burst"].append({"attempt": 2, "elapsed_s": round(time.monotonic() - stream_t0, 2), **second})
        for offset in (5, 10, 20, 30, 35):
            sleep_until(stream_t0, BURST_AT + offset)
            sample(samples, stream_t0, f"burst+{offset}s")
        next_sample = BURST_AT + 65
    else:
        sample(samples, stream_t0, "start")
        next_sample = 60

    sample_interval = 15 if DURATION <= 1800 else 60
    while time.monotonic() - stream_t0 < DURATION:
        elapsed = time.monotonic() - stream_t0
        if elapsed >= next_sample and (DURATION - elapsed) > 2:
            sample(samples, stream_t0, "")
            next_sample += sample_interval
        if elapsed >= next_sample + sample_interval:
            next_sample = elapsed + sample_interval
        remaining = DURATION - (time.monotonic() - stream_t0)
        if remaining <= 0:
            break
        if remaining > 2 and next_sample - elapsed > 2:
            time.sleep(min(remaining, next_sample - elapsed, 2.0))
        else:
            time.sleep(min(remaining, 0.5))

    sleep_until(stream_t0, DURATION)
    reader.close_stream()
    reader.join(timeout=10)
    result["finished_at"] = utc_now().isoformat().replace("+00:00", "Z")
    result["stream_error"] = result.get("stream_error") or reader.stream_error

    actual_duration = max(0.0, (reader.end_wall or time.time()) - reader.start_wall)
    counts = dict(reader.counts)
    total_events = sum(reader.counts.values())
    positions = reader.counts.get("position", 0)
    hb = sorted(reader.heartbeats)
    gaps = [round((b - a) * 1000, 1) for a, b in zip(hb, hb[1:])]
    bucket_count = int(DURATION // reader.bucket_seconds) + 1
    buckets = [reader.buckets.get(i, 0) for i in range(bucket_count)]

    stream_start_epoch = reader.start_wall
    heartbeat_times = [round(t - stream_start_epoch, 2) for t in hb] if stream_start_epoch else []

    rss_samples = [s["stats"]["rss_mb"] for s in samples if isinstance(s.get("stats"), dict) and "rss_mb" in s["stats"]]
    stats_ok = [s for s in samples if isinstance(s.get("stats"), dict) and "cpu_seconds" in s["stats"]]
    cpu_delta = None
    uptime_delta = None
    if len(stats_ok) >= 2:
        cpu_delta = round(stats_ok[-1]["stats"]["cpu_seconds"] - stats_ok[0]["stats"]["cpu_seconds"], 2)
        uptime_delta = round(stats_ok[-1]["stats"]["uptime_seconds"] - stats_ok[0]["stats"]["uptime_seconds"], 2)

    last_info = None
    for s in reversed(samples):
        if isinstance(s.get("info"), dict):
            last_info = s["info"]
            break

    result.update(
        {
            "stream_duration_s": round(actual_duration, 2),
            "stream_ended_early": bool(reader.stream_error),
            "sse_bytes_total": reader.bytes_total,
            "sse_bytes_per_second": round(reader.bytes_total / actual_duration, 2) if actual_duration else None,
            "event_counts": counts,
            "events_total": total_events,
            "positions": positions,
            "positions_per_second": round(positions / actual_duration, 3) if actual_duration else None,
            "bytes_per_event": round(reader.bytes_total / total_events, 2) if total_events else None,
            "projected_30d_gb_at_baseline_1eps": round(
                (reader.bytes_total / total_events) * 1 * 86400 * 30 / 1e9, 3
            )
            if total_events
            else None,
            "heartbeat_count": len(hb),
            "heartbeat_intervals_ms": {
                "min": min(gaps) if gaps else None,
                "avg": round(sum(gaps) / len(gaps), 1) if gaps else None,
                "max": max(gaps) if gaps else None,
            },
            "heartbeat_times_s": heartbeat_times[:5] + ["..."] + heartbeat_times[-5:]
            if len(heartbeat_times) > 12
            else heartbeat_times,
            "heartbeat_max_gap_s": round(max(gaps) / 1000, 3) if gaps else None,
            "hello": reader.hello,
            "bucket_seconds": reader.bucket_seconds,
            "event_buckets": buckets,
            "samples": samples,
            "last_info": last_info,
            "rss_mb": {
                "first": rss_samples[0] if rss_samples else None,
                "min": min(rss_samples) if rss_samples else None,
                "max": max(rss_samples) if rss_samples else None,
                "last": rss_samples[-1] if rss_samples else None,
            },
            "cpu_seconds_delta": cpu_delta,
            "uptime_seconds_delta": uptime_delta,
        }
    )
    write_result(result)
    print(json.dumps({k: v for k, v in result.items() if k not in ("samples", "event_buckets")}, indent=2))
    return 0


def write_result(result):
    out = pathlib.Path(RESULT_PATH)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {out}")


if __name__ == "__main__":
    sys.exit(main())
