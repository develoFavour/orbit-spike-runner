# orbit-spike-runner

Temporary external measurement runner for the ORBIT Phase 1 deployment spike.

- `snapshot.yml` captures `/readyz`, `/healthz`, `/demo/info` and `/demo/stats` every 10 minutes
  and commits each snapshot under `snapshots/`.
- `measure.yml` (manual dispatch) holds one SSE stream for 15+ minutes, optionally triggers one
  burst plus a conflicting second burst, samples the hub and process stats, and commits the
  result under `results/`.

No secrets are present. The repo can be deleted after the spike is recorded.
