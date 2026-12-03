# Preliminary measurements

Two small studies we ran before building anything, used in the proposal and to calibrate the
mock worker. Each folder has the script, the raw output, and a `summary.md` generated from it.

`ollama_bench/` times Qwen2.5-0.5B on Ollama (Apple M5 laptop, 45 streaming requests). The fit
TTFT ≈ 11.3 ms + 0.335 ms × input tokens and the median decode rate of 87.5 tokens/s are the
numbers the mock worker uses. To rerun it, start `ollama serve` with the model pulled, then
`python3 ollama_bench/bench.py && python3 ollama_bench/summarize.py` (needs `requests`). It takes about 8 minutes.

`burstgpt_stats/` looks at the public BurstGPT trace: request and response lengths, how much a
fixed `max_tokens` over-reserves, and how bursty the load is. The trace itself (52 MB) is not
in the repo. Download it into `burstgpt_stats/data/` first:

```bash
mkdir -p burstgpt_stats/data
curl -L -o burstgpt_stats/data/BurstGPT_1.csv https://github.com/HPMLL/BurstGPT/releases/download/v2.0/BurstGPT_1.csv
```

then run `python3 burstgpt_stats/analyze.py` (needs pandas, numpy and matplotlib). The three PNGs are the
plots we plan to reuse on the poster.
