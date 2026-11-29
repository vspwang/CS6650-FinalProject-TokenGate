# Tenant quota config

`config/tenants.yaml` defines each tenant's token quota. Package `config` loads it and is shared by the gateway and every limiter strategy:

```go
cfg, err := config.Load("config/tenants.yaml")
t, ok := cfg.Tenant(r.Header.Get("X-Tenant-ID")) // !ok -> 401 unknown tenant
```

`Load` returns a typed `*config.Config` with every default already applied. If the file is invalid it returns an error that lists every problem, and callers should refuse to start.

## Schema

```yaml
defaults:              # optional
  max_tokens: 1024     # default completion budget (default 1024)
  max_tokens_cap: 4096 # upper bound for any tenant's max_tokens (default 4096)

tenants:               # required, at least one
  tenant-small:        # tenant ID = X-Tenant-ID header value
    tpm: 2000          # required
    burst: 4000        # optional
    max_tokens: 512    # optional
    tier: standard     # optional
```

| Field | Required | Default | Rule |
|---|---|---|---|
| `<id>` (map key) | yes | – | Non-empty and unique, with no leading or trailing whitespace; must match `X-Tenant-ID` exactly |
| `tpm` | yes | – | Integer > 0. Tokens per minute, input + output (the bucket refill rate) |
| `burst` | no | `tpm` | Integer ≥ `tpm` and ≥ `max_tokens + 262`. Bucket capacity |
| `max_tokens` | no | `defaults.max_tokens` | Integer in `(0, defaults.max_tokens_cap]` |
| `tier` | no | `standard` | `standard` or `premium`. No behaviour yet; reserved for priority tiers (#42) |

The `max_tokens + 262` rule (`config.MinPromptTokens`) means a single request with a short prompt always fits in a full bucket. Without it, a tenant could have a valid-looking quota that rejects every request. If a small tenant fails this check, raise `burst` or lower its `max_tokens`.

The loader is strict:

- Unknown or misspelled fields (e.g. `tmp:`) are errors.
- Quota fields must be YAML integers. `1.5`, `1e4` and `"5000"` are rejected instead of being truncated or coerced.
- Duplicate and null (`~:`) tenant keys are errors.
