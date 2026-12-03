# API contract

The gateway, the mock worker and Ollama all speak the same OpenAI-style endpoint,
`POST /v1/chat/completions`. That is what lets the load generator talk to either the gateway or
a worker directly, and lets us swap the mock for a real model without touching the gateway.
This page describes what a client sends, what comes back, and what the gateway changes on the
way through. It also defines the per-request log line the overshoot analysis reads.

Anything marked *draft* is what the code will do for now and can still change if the team wants.

## Request

```http
POST /v1/chat/completions
Content-Type: application/json
X-Tenant-ID: tenant-small

{
  "model": "qwen2.5:0.5b",
  "messages": [{"role": "user", "content": "Say hi in three words."}],
  "stream": true,
  "max_tokens": 256
}
```

`X-Tenant-ID` is required by the gateway and must be one of the tenants in
`config/tenants.yaml`. Workers ignore it. `model` is passed through untouched (the mock
doesn't care what it says). `content` can be a string or an array of `{"type": "text", "text":
...}` parts. Any other fields are forwarded to the worker as they are.

Before forwarding, the gateway changes two things in the body:

- **`max_tokens`** is set to the value it actually reserved for. If the client didn't send one,
  that is the tenant's `max_tokens`, falling back to `defaults.max_tokens`. A larger value is
  lowered to the tenant's limit. The worker therefore never generates more than was reserved.
  *Draft:* `max_completion_tokens` is treated as a synonym, and a value ≤ 0 is rejected with 400.
- **`stream_options.include_usage`** is forced to `true` on streaming requests. Without it
  neither OpenAI nor Ollama sends token counts in a stream (we checked on Ollama 0.40.17), and
  the gateway couldn't reconcile.

## Streaming response

A normal SSE stream: one `data:` line per chunk, a blank line between chunks, `data: [DONE]` at
the end. This is a real response from Ollama (qwen2.5:0.5b, `max_tokens: 5`), trimmed to the
fields we use:

```
data: {"id":"chatcmpl-680","object":"chat.completion.chunk","created":1795825620,"model":"qwen2.5:0.5b","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello"},"finish_reason":null}]}

data: {"id":"chatcmpl-680","object":"chat.completion.chunk","created":1795825620,"model":"qwen2.5:0.5b","choices":[{"index":0,"delta":{"content":","},"finish_reason":null}]}

  ... one chunk per token: " how", " are", " you" ...

data: {"id":"chatcmpl-680","object":"chat.completion.chunk","created":1795825620,"model":"qwen2.5:0.5b","choices":[{"index":0,"delta":{},"finish_reason":"length"}]}

data: {"id":"chatcmpl-680","object":"chat.completion.chunk","created":1795825620,"model":"qwen2.5:0.5b","choices":[],"usage":{"prompt_tokens":35,"completion_tokens":5,"total_tokens":40}}

data: [DONE]
```

The last chunk before `[DONE]` has an empty `choices` and the `usage` block. The gateway reads
`usage.prompt_tokens + usage.completion_tokens` from it and reconciles with that.
`finish_reason` is `"length"` when the output hit `max_tokens` and `"stop"` when it ended on
its own.

Ollama also sends a few fields of its own (`system_fingerprint`, `timings`,
`prompt_tokens_details`). The gateway passes chunks through byte for byte, so clients should
ignore fields they don't know.

Note the prompt count: 35 tokens for a 22-character message, where our estimate said 6. Most
of the gap is the chat template, which Ollama counts as prompt; see "How much is reserved" below.

If something breaks after the stream has started, the status is already 200 and can't change.
The gateway then just ends the stream without `[DONE]`, and clients should count a stream
without `[DONE]` as failed.

## Non-streaming response

With `"stream": false` (or no `stream` field) the whole answer comes back as one JSON object,
with `usage` at the top level:

```json
{
  "id": "chatcmpl-796",
  "object": "chat.completion",
  "created": 1795825621,
  "model": "qwen2.5:0.5b",
  "choices": [{"index": 0, "message": {"role": "assistant", "content": "Hi, how are you"}, "finish_reason": "length"}],
  "usage": {"prompt_tokens": 35, "completion_tokens": 5, "total_tokens": 40}
}
```

The experiments only use streaming. The mock worker will support non-streaming too, but it
comes second.

## Errors

Errors use the same body shape as OpenAI and Ollama:

```json
{"error": {"message": "tenant over quota", "type": "quota_exceeded", "param": null, "code": null}}
```

| Status | `type` | When |
|---|---|---|
| 400 | `invalid_request_error` | Body isn't valid JSON, has no `messages`, or `max_tokens` ≤ 0 |
| 401 | `unknown_tenant` | `X-Tenant-ID` is missing or not in the config |
| 429 | `quota_exceeded` | The limiter said no |
| 502 | `worker_error` | The worker couldn't be reached or failed before sending anything |
| 503 | `limiter_unavailable` | The limiter returned an error and the gateway runs with `--on-limiter-error=closed` |
| 503 | `shutting_down` | The gateway is draining before shutdown |

The load generator only needs to tell 429 apart from the rest. A 429 is the limiter doing its
job, while everything else is a failure.

## How much is reserved

The gateway reserves `input_est + max_tokens` before forwarding a request.

`max_tokens` is the client's value, lowered to the tenant's `max_tokens` if it is bigger. If the
client doesn't send one, the tenant's `max_tokens` is used, and a tenant that doesn't set one gets
`defaults.max_tokens` (1024). With the current config, tenant-small (`max_tokens: 512`) reserves
for 512 output tokens whether a request asks for 2000 or for nothing.

`input_est` is the number of characters in all the messages' text divided by 4, rounded up
(`estimate/estimate.go`), plus `--prompt-overhead`, which is 0 by default. Characters are
Unicode characters, not bytes.

To see how far off that is, we sent different kinds of text at 50 to 4,000 characters to Ollama
(qwen2.5:0.5b) and compared the estimate with the `prompt_tokens` it reported
(`experiments/preliminary/estimate_error`). An empty message already counts as 29 tokens: that
is the chat template. The rest depends on the kind of text:

| Text | Characters per token | Estimate + 29 vs. real, at 4,000 characters |
|---|---|---|
| English prose | 5.0 | 24% too high |
| Code | 3.9–4.2 | within 5% |
| Short chat messages | 3.7 | 6% too low |
| JSON | 2.2 | 44% too low |
| Chinese | 1.6 | 59% too low |

So once the template is counted, characters / 4 is about right for English and code, which is
probably most real chat traffic (BurstGPT doesn't include the text, so we can't check). Without the 29, short prompts come out far too low (a
50-character message: 13 estimated, 38 real). Dense text like JSON or Chinese is badly
underestimated either way.

Neither direction breaks anything, because Reconcile settles the real count afterwards. An
estimate that is too high holds tokens the request won't use until it finishes, so a busy tenant
can be rejected a little early. One that is too low reserves less than the request will use, so
until it finishes the tenant can be admitted past its quota. That shows up as overshoot that
comes from the estimate, not from the strategy. It is the same for A, B and C, so comparisons
between them stay fair.

What to use:

- Against Ollama with Qwen, run the gateway with `--prompt-overhead 29`.
- Against the mock worker, keep 0. The mock reports `X-Mock-Input-Tokens` as is, with no template,
  so the load generator should send about 4 × that many characters of text. The estimate then
  matches the mock's count, and estimate error stays out of the overshoot numbers.

*Draft:* a real tokenizer would fix JSON and Chinese, but it means a new dependency and work on
every request. For this project characters / 4 is good enough.

## Mock worker extras

The mock worker accepts two optional headers so the load generator can replay a trace with the
exact lengths it was recorded with:

- `X-Mock-Input-Tokens`: the `prompt_tokens` to report and to base the prefill delay on.
  Without it the mock uses the same characters / 4 estimate as the gateway.
- `X-Mock-Output-Tokens`: how many tokens to generate. The mock still stops at `max_tokens`, so
  the actual output is `min(max_tokens, X-Mock-Output-Tokens)`. Without the header it
  generates exactly `max_tokens`.

The gateway forwards every `X-Mock-*` header to the worker, so these work through the gateway
too. Timing follows the Ollama benchmark: the first token arrives after 11.3 ms + 0.335 ms per
input token, then one token every 1/87.5 s (`--time-scale` speeds this up or slows it down).

## Other endpoints

`GET /healthz` returns 200 while the gateway accepts traffic and 503 once it starts draining,
so the load balancer stops sending it requests. `GET /metrics` is the Prometheus endpoint; the
metric names are in `metrics/metrics.go`.

## Per-request log

Every gateway appends one JSON object per request to the file given by `--log-path` (one line
each, JSONL). The overshoot analysis merges these files from all nodes, so the fields are part
of the contract. Times are Unix nanoseconds, so logs from different nodes sort together. An example line (made-up values):

```json
{"node_id":"gw-1","request_id":"5f2c9a1e","tenant":"tenant-small","admit_ts":1795825620123456789,"end_ts":1795825620612345678,"input_est":6,"max_tokens":256,"reserved":262,"result":"admitted","actual_input":35,"actual_output":5,"ttft_ms":38.2,"total_ms":488.9,"reconcile_source":"usage"}
```

| Field | Meaning |
|---|---|
| `node_id` | The gateway that handled the request (`--node-id`, or `NODE_ID` in Compose) |
| `request_id` | Unique per request, also returned to the client as `X-Request-ID` |
| `tenant` | The tenant ID, or `"unknown"` for a 401 |
| `admit_ts` | When the request arrived and was decided on |
| `end_ts` | When the response finished, or when the rejection was sent |
| `input_est` | The gateway's prompt estimate (characters / 4) |
| `max_tokens` | The value written into the forwarded request |
| `reserved` | Tokens taken by Reserve; 0 if nothing was reserved (rejected or fail-open) |
| `result` | `admitted`, `rejected_quota`, `unknown_tenant`, `bad_request`, `worker_error`, `rejected_limiter_error` or `admitted_fail_open`, the same values as the `result` metric label (see `metrics.md`) |
| `actual_input`, `actual_output` | Real token counts, from `usage` or estimated (see `reconcile_source`); 0 if not admitted |
| `ttft_ms` | Time from arrival to the first content chunk sent to the client |
| `total_ms` | Time from arrival to the end of the response |
| `reconcile_source` | `"usage"` if the worker's usage chunk arrived, `"estimate"` if the stream broke first, empty if there was no Reconcile |

For a rejected request, `input_est + max_tokens` is what it asked for. A `bad_request` row
stops before any of that is known, so those fields are 0. A `worker_error` request was reserved
and is still reconciled, from the estimate since no usage came back. A fail-open request has
`reserved` 0 but real `actual_*` values, because it used capacity the limiter never saw.

*Draft:* when the stream breaks, the estimate is `input_est` plus the number of content chunks
already streamed (the mock sends one token per chunk; for Ollama it's close).
