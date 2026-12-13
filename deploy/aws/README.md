# deploy/aws

The TokenGate cluster on EC2, with gateways across three availability zones (#44): the
[normal-load](../../experiments/README.md#scenarios) experiment again, on real machines and
cross-AZ round trips, compared with the local Compose cluster. Built for an AWS Academy
Learner Lab account, budget under $20.

```
                 AZ a                              AZ b                AZ c
  client: loadgen -> HAProxy ──round robin──> gw-1, gw-4         gw-2, gw-5          gw-3
  infra:  Toxiproxy -> Redis, Prometheus      (each gateway host also runs its own mock worker)
```

| Host | AZ | Runs |
|---|---|---|
| `infra` | a | Redis (`127.0.0.1:6380`), Toxiproxy (`:6379` → Redis), Prometheus (`:9090`) |
| `client` | a | HAProxy (`:8080`, stats `:8404`), `loadgen`, [`experiments/aws/run.sh`](../../experiments/aws/run.sh) |
| `gw-1` … `gw-5` | a b c a b | gateway (`:8080`, gossip `:7946`) and one mock worker (`:8000`) |

- All c7g.large (Graviton, 2 vCPU), Amazon Linux 2023, containers on the host network.
  Graviton runs the same arm64 images as an Apple-silicon laptop.
- **Each gateway has its own worker on the same host**, so the only cross-AZ hop a request adds
  is the limiter's: Redis for A and B, gossip for C. Redis sits in AZ a: gw-2, gw-3 and gw-5
  reach it across AZs.
- The client → gateway hop crosses AZs for 3 of 5 requests. That shows in `client_*` latency,
  not in `gw_*`.
- Same images, `tenants.yaml`, scenario and gateway settings as local runs. Addresses are private
  IPs instead of service names. `GOSSIP_BIND` is set to the host's IP so memberlist advertises it
  rather than `docker0`'s. Grafana isn't deployed: use Prometheus through a tunnel.

## Cost guards

About **$0.55/h** for the 7 hosts (on-demand price, public IPv4 and 12 GB gp3 each). One
4-hour session costs ~$2.20.

| Guard | What |
|---|---|
| AWS spending alert (`budget.sh`, optional) | A monthly AWS cost budget, `tokengate-p44-ec2`, set to this month's spend so far + $10, with **credits excluded** (Learner Lab pays with credits, so a budget that counts them reads ~$0 and never fires). Emails at 50 / 80 / 100 % actual and 100 % forecast; billing data lags by hours. `up.sh` warns without one. Each run's `meta.json` records it (`aws.budget`) |
| TTL on every host | Powers off, and so **terminates**, 230 min after each boot (`TTL_MINUTES`). `./deploy/aws/ttl.sh` shows the times; `./deploy/aws/ttl.sh 60` resets them all to 60 min from now |
| `run.sh` cost cap | Refuses a run that would take the cluster's estimated spend past `COST_CAP_USD` (default $9) |
| `down.sh` | `terraform destroy`, then fails if any instance or volume tagged `Project=tokengate-p44` is left |
| Learner Lab session end | Stops (doesn't delete) the hosts. Restarting the lab starts them again with new public IPs; the scripts look IPs up each time |

`./deploy/aws/cost.sh` estimates this cluster's spend so far. For the real total use the lab's
"Used $X of $50" and `./deploy/aws/budget.sh status`.

## Token-budget alerts

#44's "budget alert" is a **token** budget alert: Prometheus on `infra` evaluates
[`../prometheus/rules/token-budget.yml`](../prometheus/rules/token-budget.yml), the same rules as
the local cluster, every 5 s:

| Alert | Fires when, per tenant, cluster-wide |
|---|---|
| `TenantNearTokenBudget` (warning) | Tokens used in the last 60 s ≥ 90 % of `tpm`, for 10 s |
| `TenantOverTokenBudget` (critical) | Tokens used in the last 60 s > 2 × `tpm` = `burst + tpm`, more than any correct limiter admits: overshoot |

`experiments/aws/run.sh` refuses to start a run unless both are loaded and healthy ("on before
launch"), and records in `meta.json` the rules (`aws.token_alert_rules`) and how many seconds each
fired per tenant (`aws.token_alerts_fired_s`). See them live with
`./deploy/aws/ssh.sh -L 9090:localhost:9090 infra`, then `localhost:9090/alerts`.

## Run

Needs the AWS CLI, Terraform, jq, Docker, Go and Python 3 on the laptop.

1. Start the Learner Lab session and paste *AWS Details → AWS CLI* into `~/.aws/credentials`
   (it expires with the session).
2. Optional: turn on an AWS spending alert (it stays until deleted):
   ```bash
   BUDGET_EMAIL=you@example.edu ./deploy/aws/budget.sh create
   ```
3. Create the cluster and set it up (~6 min). Terraform shows its plan and asks first.
   ```bash
   ./deploy/aws/up.sh
   ```
4. Run the experiments on the client, in tmux so they survive the laptop sleeping (~2 h 10 min):
   ```bash
   ./deploy/aws/ssh.sh client
   tmux new -s runs
   ./tokengate/experiments/aws/run_all.sh
   ```
   Detach with `Ctrl-b d`; `tmux attach -t runs` after logging in again.
5. Back on the laptop, copy the results and analyze them. Safe to run at any time, also while
   runs go on:
   ```bash
   ./experiments/aws/pull.sh
   ```
6. Destroy everything:
   ```bash
   ./deploy/aws/down.sh
   ```

After a code change, rerun `./deploy/aws/setup.sh`: it rebuilds the images, sends only those that
changed and records the new commit. After your IP changes, rerun `up.sh`: it only updates the
security group.

### Other commands

```bash
./deploy/aws/ssh.sh gw-3 docker logs --tail 20 gateway
./deploy/aws/ssh.sh -L 8404:localhost:8404 client     # HAProxy stats: localhost:8404/stats
./deploy/aws/ssh.sh -L 9090:localhost:9090 infra      # Prometheus: localhost:9090
./deploy/aws/ttl.sh                                   # when each host powers off
./deploy/aws/cost.sh
```

On the client, one run: `./tokengate/experiments/aws/run.sh <strategy> normal <rep>`, with the same
env overrides as [`experiments/run.sh`](../../experiments/run.sh), except `FAULTS` and `TRANSFORM`.

## Results

Run ids get an `aws` tag: `redis-normal-n5-s6-aws-r1`. They land in `experiments/results/` and
`experiments/results/summary.csv` like local runs. `meta.json` also has an `aws` block: region,
instance type, each host's AZ, and each host's clock offset from Amazon Time Sync at the end of
the run. `analyze.py` merges the gateways' logs in time order, so cross-host offsets matter:
they should be well under 1 ms, against its 50 ms slack. `added_gw_ttft_*` is measured against the
EC2 `none` run, not the local #28 baseline.

## Files

| File | What | Runs on |
|---|---|---|
| `main.tf` | Key pair, security group (SSH from your /32, anything inside the group), 7 instances | laptop |
| `user-data.sh` | Installs Docker, tmux, rsync; the TTL service | every host, at boot |
| `lib.sh` | Shared: SSH options, hosts from `describe-instances`, $/h estimate | laptop |
| `up.sh`, `setup.sh`, `down.sh` | Create, prepare, destroy | laptop |
| `budget.sh` | Create, check (`status`) or delete the optional AWS spending alert | laptop |
| `ssh.sh`, `ttl.sh`, `cost.sh` | SSH by role, power-off timer, spend estimate | laptop |
| `remote/infra.sh` | Start Redis, Toxiproxy, Prometheus; `reset-redis` between runs | infra |
| `remote/gateway.sh` | Start or stop the gateway and its worker; clear its log | gw-i |
| `remote/lb.sh` | Start HAProxy with the generated `haproxy.cfg` | client |
| `remote/prometheus.yml`, `remote/toxiproxy.json` | Prometheus and Toxiproxy configs for the host network | infra |
| [`../../experiments/aws/`](../../experiments/aws/) | `run.sh` and `run_all.sh` (client), `pull.sh` (laptop) | |

Terraform state (`terraform.tfstate`) stays on the laptop that ran `up.sh` and is gitignored. If
it's lost, `down.sh` can't destroy the cluster: delete the instances tagged
`Project=tokengate-p44` in the EC2 console (us-west-2), then the security group and key pair
named `tokengate-p44-…`.
