# Prompt estimate vs. real token count

`measure.py` sends prose, code, JSON, Chinese and short chat messages at 50 to 4,000 characters
to Ollama (qwen2.5:0.5b) and compares `usage.prompt_tokens` with the gateway's estimate,
characters / 4. Results are in `results.csv`; what they mean is in `docs/api.md` under
"How much is reserved".

To rerun it, start `ollama serve` with the model pulled, then `python3 measure.py` (needs
`requests`). It takes a few seconds.
