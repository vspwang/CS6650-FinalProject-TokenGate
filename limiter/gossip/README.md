# limiter/gossip

Strategy C: decentralized gossip leasing via hashicorp/memberlist.

**Owner: Hanyu.** So far: `mlnet/`, the membership layer on memberlist (#20); `core/`, the state machine, and `wire/`, the message format (#21–#23); the node layer in this package (`node.go`), which runs one node (#22, #23); the simulator (`sim/`, with its fake network `memnet/`); and the adapter (`adapter.go`), `gossip.New`, which implements `limiter.Limiter` (see `../limiter.go`) and sets C's three metrics (#21). The design is in [`docs/gossip.md`](../../docs/gossip.md).

The gateway selects it with `--limiter=gossip` (`cmd/gateway/limiters.go`).

The gateway builds C's `Cluster` with `gossip.ClusterFromEnv`, which defaults the gossip port to 7946; a hand-built `Cluster` with port 0 gets a random port. The cluster experiments set `SIZING_PROMPT=3389` ([`docs/gossip.md`](../../docs/gossip.md) §2); without it C sizes holders for a 262-token prompt, the default `deploy/gen-gateways.sh` passes.

`tools/partition.sh` splits the gateways into two groups that both keep serving, for the partition experiment (#36): `limiter/gossip/tools/partition.sh cut gw-1,gw-2,gw-3 gw-4,gw-5`, then `heal` (and `status`). It needs Docker and the `tokengate/gateway:dev` image (or `NETCTL_IMAGE` set to any image with `sh` and `iptables`), and `NODES` when N isn't 5.
