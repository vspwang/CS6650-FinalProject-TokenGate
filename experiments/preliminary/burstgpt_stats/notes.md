## Assumptions

- **Failed requests** are rows with `Response tokens` == 0, as the README defines them. They are excluded from every statistic: lengths, reservation, burstiness and concurrency. Of the 25443 excluded rows, 25427 also have `Request tokens` == 0.
- **Quantiles** use linear interpolation (pandas default), which is why some values are fractional (e.g. output P99 = 1505.07).
- **max_tokens is not in the trace.** Every reservation policy is an assumption. The "P99" policy uses the overall output P99 rounded up to an integer (1506), because max_tokens must be an integer.
- **Truncated requests use exactly the cap:** actual usage = input + min(output, max_tokens). This differs from a plain input + output; the unclipped version would give negative unused tokens for requests over the cap. The truncated share is reported separately.
- **Tokens per minute** counts input + output tokens, assigned to the request's arrival minute (not spread over its duration).
- **Burstiness bins** are fixed 1-minute windows from the first to the last arrival. Minutes with no arrivals count as 0 and are included in the mean and P99.
- **Concurrency uses our mock-worker latency** (11.3 ms + 0.335 ms × input_tokens, then 87.5 tok/s decode), applied to every request regardless of model. It does not reflect the original Azure ChatGPT/GPT-4 service. Arrival timestamps have 1 s resolution, and 64.5544% of analyzed requests share their arrival second with another request, so same-second arrivals are treated as simultaneous.

## Observations

- **Output lengths are dominated by very short responses.** 35.1671% of analyzed requests have ≤ 10 output tokens. Exactly 7 tokens accounts for 13.9627% (196077 requests, 187393 of them ChatGPT API log), and exactly 2 tokens for 7.8064% (109625). These are probably automated API callers with fixed short answers. They explain the steps in the output CDF and the low medians, and they make fixed-cap reservation look especially wasteful.
- **Output lengths cluster at service caps.** ChatGPT's maximum output is exactly 4096, and Conversation log's maximum is exactly 2048 (55 Conversation log requests sit at exactly 2048, 56 overall). This suggests the original service enforced output caps. Only 3 requests exceed 4096 (two GPT-4 API requests at 7315 and one at 4187), which is the whole 0.0002% truncated share for the 4096 policy.
- **The peak minute is a single GPT-4 API burst.** The peak of 1095 requests/minute is at day 35.4625 of the trace: 1090 of those 1095 requests are GPT-4 API log, and the next four minutes also exceed 850 requests each. The median minute has 2.0 requests, and 27623 of the 87833 minutes (31.4495%) have none.
- **Modeled concurrency is low most of the time.** The median in-flight count is 0, because the trace averages 15.98822766 requests per minute and the modeled median duration is 0.5801339286 s. The P99 is 10 and the peak is 44. For load tests, the trace's arrival rate would need scaling up (as the README suggests) to exercise the gateway.
