# limiter/gossip

Strategy C: decentralized gossip leasing via hashicorp/memberlist.

**Owner: Hanyu.** So far: `mlnet/`, the membership layer on memberlist (#20). The design is in [`docs/gossip.md`](../../docs/gossip.md). The package must implement `limiter.Limiter` (see `../limiter.go`).

The gateway selects it with `--limiter=gossip` once it exists.
