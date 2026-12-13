# docs

Design notes and contracts.

- [`architecture.md`](architecture.md): how the system fits together, and how A, B and C compare
- [`api.md`](api.md): the API shared by the gateway, the mock worker and Ollama, plus the per-request log format (#3)
- [`metrics.md`](metrics.md): Prometheus metric names and labels (#5)
- [`gossip.md`](gossip.md): Strategy C design (#19)
- [`project-management.md`](project-management.md): how we split the work, plan against what happened, problems along the way

Elsewhere: [`../demo/`](../demo/) runs the cluster in front of Ollama, and
[`../experiments/`](../experiments/) has the experiment runner and the results.
