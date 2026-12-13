# Demo with a real model

The same cluster as the experiments, but in front of Ollama serving qwen2.5:0.5b instead of
the mock workers: three gateways, strategy A. Ollama runs on the host so it can use the
Mac's GPU.

Needs Docker, `curl`, `jq`, and Ollama running with the model pulled
(`ollama pull qwen2.5:0.5b`, then `ollama serve`). From the repo root:

```bash
./demo/run.sh
```

It starts the cluster and pauses between steps. If the cluster is already up, use
`SKIP_UP=1 ./demo/run.sh`. Stop it with `./deploy/cluster.sh 3 down`.

`ollama.yml` points gw-1 to gw-3 at the host's Ollama and sets `--prompt-overhead 29` for
Qwen's chat template (see "How much is reserved" in `docs/api.md`).

## What it shows

1. A streamed answer from tenant-large.
2. Six requests at once from tenant-small (2,000 TPM). Each reserves 549 tokens (8 prompt +
   29 template + 512 `max_tokens`), so three fit and three get 429.
3. Two seconds later another request gets through: each answer used about 40 tokens, and
   Reconcile returned the rest right away.

A run on an M-series Mac, ending with the gateways' log lines:

```
  request 1  200  Red
  request 2  200  Red.
  request 3  429  quota_exceeded
  request 4  429  quota_exceeded
  request 5  200  Red.
  request 6  429  quota_exceeded

  request 7  200  Dog

  node  result           reserved    used
  gw-1  rejected_quota         0       0
  gw-3  admitted             549      40
  gw-2  admitted             549      39
  gw-2  rejected_quota         0       0
  gw-1  rejected_quota         0       0
  gw-3  admitted             549      40
  gw-1  admitted             549      39
```

The requests land on all three gateways but share one quota, since A keeps it in Redis. The
prompt estimate (8 + 29 = 37) matched Ollama's count exactly.

Grafana after three runs:

![Grafana after three demo runs](grafana.png)

In "Reservation accounting", reserved and refunded nearly overlap and used stays close to
zero. The tenant-small panel goes above its quota line only because it scales a 30 s window
up to a per-minute rate; at most 1,647 tokens were reserved at once.
