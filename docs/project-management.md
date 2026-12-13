# Project management

How we split the work, how the plan played out, and what we ran into. The
[issues](https://github.com/vspwang/CS6650-FinalProject-TokenGate/issues?q=is%3Aissue) and
[pull requests](https://github.com/vspwang/CS6650-FinalProject-TokenGate/pulls?q=is%3Apr) have the
full record.

## Breaking the problem down

We started by agreeing on the shared contracts (Day 0): the `Limiter` interface, the worker API
and log format, the tenant config and the metric names. Each part then got a stand-in so it could
be built before the real thing existed: an in-memory stub limiter, a mock worker that streams like
Ollama, a conformance test suite for every strategy, and a simulator for C.

After that came three milestones, each ending in a check that the pieces work together:

1. Gateway + strategy A + load generator end to end
2. B and C plugged in, switchable with `--limiter`
3. Fault-injection experiments, demo and report

All 44 issues were written up front, each with an owner, a milestone and a "done when" checklist.

## Who did what

| | Area |
|---|---|
| Aarushi | The test bed: the Compose cluster, monitoring, the BurstGPT load generator, fault injection, the experiment runner and analysis, and most of the experiment runs |
| Hanyu | Strategy C, gossip leasing, from design to simulator to running behind the gateway, and the partition experiment |
| Vesper | The request path: the gateway, the mock worker and the prompt estimate. Also the repo setup, the `Limiter` interface and API contract, and the real-model demo |
| Yanni | The Redis-based strategies, A (centralized) and B (local + sync); the tenant config (a shared contract); the conformance test suite every strategy runs; and the Redis-crash experiment |

Every change went through a pull request with CI (`go vet`, `go test -race`). Changes to a shared
contract waited for a team review.

## Plan against what happened

| Milestone | Planned | Done |
|---|---|---|
| Contracts | Nov 27 | Nov 27 – Dec 1 |
| 1. A end to end | Dec 2 | Gateway, mock worker, cluster Dec 1; A Dec 9 |
| 2. B and C | Dec 8 | C Dec 2; B Dec 9 |
| 3. Experiments | Dec 14 | Dec 10–13 |

Integration happened in a different order than planned: C was behind the gateway first, then A
and B. Since everything else ran on the stub in the meantime, nobody was blocked. We dropped two
stretch goals (#42, #43) to keep time for the experiments, and did the third, an EC2 run (#44).

## Problems we ran into

Most were caught by tests or by the experiments themselves.

- **Prompt estimate too low.** Ollama counts 29 tokens of chat template that characters / 4
  doesn't see. Measured and added `--prompt-overhead` (#64).
- **HAProxy delayed the first chunk** of every stream by about 81 ms. Fixed with
  `option http-no-delay` (#67).
- **C's holders all landed on one gateway**, because the hash barely changed between gateway
  names. Switched to SHA-256 (#69).
- **Edge cases in B's Redis fallback**, found by the Redis-crash experiment (#75) and fixed in #77.
- **Stale logs from a bigger cluster** could mix into a later run. The runner now copies only
  gw-1..N (#83).

## What changed from the proposal

- **Strategy C** gives each tenant's quota to a few "holder" gateways instead of splitting it
  across all of them, since an even split was smaller than one request for small tenants.
- **The prompt estimate** accounts for the chat template.
- **Experiments** gained a no-limiter baseline, a cluster-size sweep and an EC2 run.
- **A real-model demo** runs the cluster in front of Ollama.
