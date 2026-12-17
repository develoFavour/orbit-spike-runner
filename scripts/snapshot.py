#!/usr/bin/env python3
"""Capture one point-in-time snapshot of the ORBIT public demo from an external host."""
import datetime
import json
import os
import pathlib
import time
import urllib.error
import urllib.request

BASE = os.environ.get("ORBIT_BASE_URL", "https://orbit-demo-83cu.onrender.com").rstrip("/")


def get(path, timeout=45):
    started = time.monotonic()
    req = urllib.request.Request(BASE + path, headers={"User-Agent": "orbit-spike-runner"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                body = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                body = raw.decode("utf-8", "replace")[:2000]
            return {
                "status": resp.status,
                "ms": round((time.monotonic() - started) * 1000, 1),
                "body": body,
            }
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = raw.decode("utf-8", "replace")[:2000]
        return {
            "status": exc.code,
            "ms": round((time.monotonic() - started) * 1000, 1),
            "body": body,
        }
    except Exception as exc:
        return {"error": repr(exc), "ms": round((time.monotonic() - started) * 1000, 1)}


def main():
    now = datetime.datetime.now(datetime.timezone.utc)
    snapshot = {
        "ts": now.isoformat().replace("+00:00", "Z"),
        "run_id": os.environ.get("GITHUB_RUN_ID", "local"),
        "event": os.environ.get("GITHUB_EVENT_NAME", "local"),
        "base_url": BASE,
    }
    for name, path in (
        ("readyz", "/readyz"),
        ("healthz", "/healthz"),
        ("info", "/demo/info"),
        ("stats", "/demo/stats"),
    ):
        snapshot[name] = get(path)

    out_dir = pathlib.Path("snapshots")
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    out = out_dir / f"{stamp}-{snapshot['run_id']}.json"
    out.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
