# Sandbox density for RL workloads

Optimize **successful rollouts per worker-hour** at a fixed workload, with
limits on tail latency and failures. Also track trainer time lost waiting for
sandboxes. The baseline below is revision `ff6db0e` with shared CPU workers,
parkable managed processes and model calls through a node-local relay.

## What the baseline showed

1. **Cold capacity.** Workers sampled cgroup memory every second but sent
   `memory_observation: null`. The autoscaler could not learn from these runs.
   The worker now reports cached resident plus swapped bytes for the running
   generation when the sample is at most 2.5 seconds old. Worker admission
   and sandbox limits remain independent of this forecast.
2. **Waiting CPU.** The 10 ms policy read `cpu.stat` for every outstanding
   call even after a successful pause. At 400 waits this approaches 40,000
   reads/s before accounting for scan time. A local probe of 200 reads of one
   hot cgroup plus 200 marker checks took 1.68 ms at the median, versus
   0.19 ms for marker checks alone. Paused guests now leave the fast polling
   set. A reply triggers a wake immediately. A one-second refresh catches
   external thaws, and the fast watch still retries failed wakes. In the
   scheduler test, 400 paused guests incurred zero additional CPU counter
   reads over two simulated seconds. One reply woke just its recipient.

### Cold-start planning experiment

Use the workload in `tests/test_usage_history.py` with prepared demand from
one image, 4 vCPU, a 4,096 MiB memory limit and a 576 MiB initial disk claim.
Run `demand_with_usage_forecast` followed by `evaluate_scale` on an empty
fleet. Compare empty history with a 1,500 MiB observation. The planner adds
25% to observed usage and targets 80% memory utilization. Set node, create
and provisioning limits high enough to see the full decision.

| Prepared sandboxes | Worker vCPU / RAM | Empty history | With observation |
| ---: | ---: | ---: | ---: |
| 100 | 48 / 180 GiB | 3 workers | 2 workers |
| 10,000 | 32 / 96 GiB | 521 workers | 239 workers |

These are simulated capacity requests. Actual cost depends on memory peaks,
startup concurrency, CPU use, scale-down and the fraction of time agents wait.

With history populated, forecasting each request used to scan all records.
For 10,000 individual requests spread evenly across 1,000 images, indexing
the peaks once per cycle reduced a local forecast from 2.24 s to 49 ms with
the same result. This measures only `demand_with_usage_forecast`.

## Measure on staging

Sweep 50, 100, 200, 400 and 800 sandboxes per worker until latency or safety
limits are reached. Hold tasks, images and model delays fixed. Repeat with
synchronized replies, cold images and warm images. Record incremental RAM and
swap per running, paused and parked sandbox, idle CPU, create throughput,
p95/p99 time to first command and reply-to-resume latency, completed rollouts,
OOMs, admission refusals and storage pressure.

First compare `sandbox.direct_quota_dir_workspaces` on and off. Shared XFS
directories avoid per-sandbox devices and formatting but move copying to
portable capture. Verify quotas, capture, restore and recovery under load.
Then profile gVisor sentry and gofer memory and shared image pages. Saving
50 MiB per sandbox would free about 488 GiB at 10,000 sandboxes. If replies
queue behind pauses or swap reads, test prioritizing wakes and tuning reclaim
against measured wait lengths.
