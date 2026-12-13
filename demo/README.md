# Demo with a real model

The experiments run against the mock worker. This shows the same cluster in front of a real
model: three gateways with strategy A, and Ollama serving qwen2.5:0.5b on the host. Ollama
runs outside Docker so it can use the Mac's GPU, and the gateways reach it at
`host.docker.internal:11434`.

You need Docker, `curl`, `jq` and Ollama with the model pulled:

```bash
ollama pull qwen2.5:0.5b
```

```bash
ollama serve
```

Then, from the repo root:

```bash
./demo/run.sh
```

It starts the cluster with `demo/ollama.yml` on top of the usual Compose files and waits for
enter between steps, so you can talk through each one. With the cluster already up, run
`SKIP_UP=1 ./demo/run.sh` instead. To stop it, use `./deploy/cluster.sh 3 down`.

`ollama.yml` only changes the gateways' `WORKERS` and sets `--prompt-overhead 29` for
Qwen's chat template (see "How much is reserved" in `docs/api.md`). It covers gw-1 to gw-3,
so use it with 3 gateways.

## What it shows

1. A streamed answer from tenant-large, printed as it arrives.
2. Six requests at once from tenant-small (2,000 TPM). Each reserves 549 tokens: 8 for the
   prompt, 29 for the template and 512 for `max_tokens`. Three fit, the other three get 429.
   Which three is down to timing.
3. Two seconds later one more request gets through. The answers used about 40 tokens each,
   and Reconcile gave the rest back right away instead of holding it for a minute.

At the end it prints the gateways' log lines for tenant-small. A run on an M-series Mac:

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

The requests are spread over all three gateways. They still share one quota because
strategy A keeps the bucket in Redis. Ollama counted 37 prompt tokens, and the gateway
estimated 8 + 29 = 37.

The Grafana dashboard at http://localhost:3000 shows the same thing over time. This is after
three runs in a row:

![Grafana after three demo runs](grafana.png)

In "Reservation accounting", reserved and refunded almost overlap and used stays near zero:
each request held 549 tokens and gave nearly all of them back when it finished. The
tenant-small panel peaks above its 2,000 quota line only because it turns a 30 s window
into a per-minute rate. At most three requests, 1,647 tokens, were ever reserved at once.
