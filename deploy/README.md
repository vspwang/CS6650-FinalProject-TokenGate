# deploy

Docker Compose cluster: HAProxy load balancer, N gateways (`gw-1` … `gw-N`), Redis, four
mock workers. Needs only Docker.

## Run

```bash
./deploy/cluster.sh 5 up -d --build           # 5 gateways, in-memory stub (default)
LIMITER=redis  ./deploy/cluster.sh 5 up -d    # strategy A
LIMITER=sync   ./deploy/cluster.sh 5 up -d    # strategy B
LIMITER=gossip ./deploy/cluster.sh 10 up -d   # strategy C, 10 gateways
./deploy/cluster.sh 5 ps
./deploy/cluster.sh 5 down                    # use the same N as for up
```

- N is 2–10 (experiments use 5–10). `cluster.sh N <args>` is `docker compose <args>` on
  this cluster, so any Compose command works.
- To switch `LIMITER`, run `up -d` again with the new value; Compose recreates the gateways.
- Per-run env vars: `LIMITER` (`memory` | `redis` | `sync` | `gossip`), `ON_LIMITER_ERROR`
  (`open` | `closed`, default `open`), `SIZING_PROMPT` (C only, default 262).
- `STANDIN=1` replaces gateways and workers with a plain HTTP server (`traefik/whoami`) to
  test the LB, network and failover without our images.

## Endpoints

| What | Where |
|---|---|
| Client traffic (LB) | `localhost:8080` |
| HAProxy stats | `localhost:8404/stats` |
| Redis | `localhost:6379` |
| Gateway request logs | `deploy/logs/gw-i.jsonl` (gitignored) |

## Files

| File | What |
|---|---|
| `cluster.sh` | Entry point: generates the gateway file for N, then runs Compose |
| `docker-compose.yml` | LB, Redis, workers, network |
| `gen-gateways.sh` | Gateway template; writes `gateways.nN.yml` |
| `gateways.nN.yml` | Generated on every run and gitignored. Don't edit; change `gen-gateways.sh` |
| `haproxy.cfg` | Lists gw-1 … gw-10; gateways that aren't running stay DOWN |

Gateways are separate services, not `--scale` replicas: strategy C needs a stable, known
node ID per gateway.

## Network

`172.28.0.0/24`. Use service names inside the cluster; fixed IPs exist for HAProxy and
partition experiments.

| Service | Address |
|---|---|
| `lb` | 172.28.0.2 |
| `redis` | 172.28.0.5:6379 |
| `gw-i` | 172.28.0.(10+i):8080, gossip 7946 TCP+UDP |
| `worker-i` | 172.28.0.(20+i):8000 |

- HAProxy checks `GET /healthz` every 500 ms; two failures mark a gateway DOWN (~1 s).
- Requests are never retried on another gateway (would reserve tokens twice).
- Gateways have `restart: "no"`, so a killed gateway stays down.
- N tops out at 10: gw-11 would collide with worker-1's IP.

## Gateway environment

The gateway must read these (directly or as flag defaults):

| Variable | Value |
|---|---|
| `NODE_ID` | `gw-i` |
| `NODES` | `gw-1,…,gw-N`, same on every gateway |
| `SEEDS` | `gw-1:7946,gw-2:7946` |
| `LIMITER`, `ON_LIMITER_ERROR`, `SIZING_PROMPT` | from the host |
| `LISTEN_ADDR` | `:8080` |
| `TENANTS_CONFIG` | `/etc/tokengate/tenants.yaml` (from `config/tenants.yaml`) |
| `REDIS_ADDR` | `redis:6379` |
| `WORKERS` | `http://worker-1:8000,…,http://worker-4:8000` |
| `LOG_PATH` | `/logs/gw-i.jsonl` |

Workers get `LISTEN_ADDR=:8000`.
