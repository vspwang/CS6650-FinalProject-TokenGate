# limiter/gossip

Strategy C: decentralized gossip leasing via hashicorp/memberlist.

**Owner: Hanyu.** So far: `mlnet/`, the membership layer on memberlist (#20); `core/`, the state machine, and `wire/`, the message format (#21–#23); and the node layer in this package (`node.go`), which runs one node (#22, #23). The design is in [`docs/gossip.md`](../../docs/gossip.md). The package must implement `limiter.Limiter` (see `../limiter.go`); that adapter comes in a later PR.

The gateway selects it with `--limiter=gossip` once it exists.
