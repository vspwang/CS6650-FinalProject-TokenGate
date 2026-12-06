# experiments

Experiment runner, overshoot analysis from merged gateway logs, and plots (#28, #31-#37).

**Owner: Aarushi.**

| Folder | What |
|---|---|
| [`baseline/`](baseline/) | No-limiter latency baseline (#28) |
| [`preliminary/`](preliminary/) | Pre-build measurements: BurstGPT stats, Ollama bench, estimate error |

Faults for #34–#36 (gateway crash, Redis crash, partition) come from
[`deploy/fault.sh`](../deploy/fault.sh); its timestamps land in `deploy/logs/faults.jsonl`.
