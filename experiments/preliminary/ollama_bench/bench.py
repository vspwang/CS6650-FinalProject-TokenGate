"""Benchmark qwen2.5:0.5b on Ollama: TTFT, prefill rate and decode rate.

For every (input size, max_tokens) combination and repetition, sends:
  1. POST /v1/chat/completions, stream=true  -> client-side TTFT and total time
  2. POST /api/generate,        stream=false -> Ollama's own timings (cross-check)
Writes one CSV row per request to results.csv, warm-up info to warmup.json,
and machine info to machine.json. Run summarize.py afterwards.
"""
import csv, json, os, platform, subprocess, time, uuid
import requests

HOST = "http://localhost:11434"
MODEL = "qwen2.5:0.5b"
INPUT_SIZES = [50, 500, 2000]      # target input tokens (approximate)
MAX_TOKENS = [64, 256, 1024]
REPS, WARMUPS = 5, 2

# ~13 tokens per sentence with Qwen's tokenizer; actual counts are recorded per request.
SENTENCE = "The quick brown fox jumps over the lazy dog near the quiet river bank. "
TASK = "Ignore the filler text above. Write a long, detailed story about a lighthouse keeper."


def make_prompt(target_tokens):
    # A unique nonce at the very start defeats Ollama's KV prefix cache,
    # so every request pays the full prefill cost.
    filler = SENTENCE * max(0, (target_tokens - 30) // 13)
    return f"[run {uuid.uuid4().hex[:8]}] {filler}\n\n{TASK}"


def openai_stream(prompt, max_tokens):
    body = {"model": MODEL, "messages": [{"role": "user", "content": prompt}],
            "stream": True, "temperature": 0, "max_tokens": max_tokens,
            "stream_options": {"include_usage": True}}
    t0 = time.perf_counter()
    ttft, chunks, usage, finish = None, 0, {}, None
    with requests.post(f"{HOST}/v1/chat/completions", json=body, stream=True, timeout=600) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if not line.startswith(b"data: ") or line == b"data: [DONE]":
                continue
            msg = json.loads(line[6:])
            usage = msg.get("usage") or usage
            for ch in msg.get("choices", []):
                if ch.get("delta", {}).get("content"):
                    chunks += 1
                    if ttft is None:
                        ttft = time.perf_counter() - t0
                finish = ch.get("finish_reason") or finish
    total = time.perf_counter() - t0
    in_tok = usage.get("prompt_tokens")
    out_tok = usage.get("completion_tokens", chunks)
    return {"api": "openai_stream", "input_tokens": in_tok, "output_tokens": out_tok,
            "content_chunks": chunks, "ttft_s": ttft, "total_s": total, "stop_reason": finish,
            # prefill rate includes HTTP/templating overhead, since it is client-side
            "prefill_tps": in_tok / ttft if in_tok and ttft else None,
            # first token arrives at TTFT; the remaining (n-1) tokens are decode
            "decode_tps": (out_tok - 1) / (total - ttft) if ttft and out_tok > 1 else None}


def native_generate(prompt, max_tokens):
    body = {"model": MODEL, "prompt": prompt, "stream": False,
            "options": {"temperature": 0, "num_predict": max_tokens}}
    t0 = time.perf_counter()
    r = requests.post(f"{HOST}/api/generate", json=body, timeout=600)
    total = time.perf_counter() - t0
    r.raise_for_status()
    d = r.json()
    ns = 1e9
    pe_s, ev_s = d["prompt_eval_duration"] / ns, d["eval_duration"] / ns
    return {"api": "native", "input_tokens": d["prompt_eval_count"], "output_tokens": d["eval_count"],
            "total_s": total, "stop_reason": d.get("done_reason"),
            "load_s": d.get("load_duration", 0) / ns, "prompt_eval_s": pe_s, "eval_s": ev_s,
            "server_total_s": d["total_duration"] / ns,
            "prefill_tps": d["prompt_eval_count"] / pe_s if pe_s else None,
            "decode_tps": d["eval_count"] / ev_s if ev_s else None}


def machine_info():
    sh = lambda c: subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()
    return {"os": f"{platform.system()} {platform.release()} ({sh('sw_vers -productVersion')})",
            "cpu": sh("sysctl -n machdep.cpu.brand_string") or platform.processor(),
            "cpu_cores": sh("sysctl -n hw.ncpu"),
            "ram_bytes": sh("sysctl -n hw.memsize"),
            "gpu": sh("system_profiler SPDisplaysDataType | grep -E 'Chipset Model|Total Number of Cores'"),
            "ollama_version": requests.get(f"{HOST}/api/version").json()["version"],
            "loaded_models": requests.get(f"{HOST}/api/ps").json()}  # shows size_vram (GPU offload)


def main():
    os.chdir(os.path.dirname(os.path.abspath(__file__)))  # write outputs next to this script
    start = time.perf_counter()
    # Unload the model so warm-up #1 shows the cold-load cost.
    requests.post(f"{HOST}/api/generate", json={"model": MODEL, "keep_alive": 0})
    time.sleep(1)
    warm = [native_generate(make_prompt(50), 16) for _ in range(WARMUPS)]
    json.dump(warm, open("warmup.json", "w"), indent=2)
    print("warm-up load_s:", [w["load_s"] for w in warm])

    fields = ["target_input", "max_tokens", "rep", "api", "input_tokens", "output_tokens",
              "content_chunks", "ttft_s", "total_s", "prefill_tps", "decode_tps", "stop_reason",
              "load_s", "prompt_eval_s", "eval_s", "server_total_s"]
    with open("results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for size in INPUT_SIZES:
            for mt in MAX_TOKENS:
                for rep in range(1, REPS + 1):
                    for fn in (openai_stream, native_generate):  # fresh prompt each call
                        row = fn(make_prompt(size), mt)
                        row.update(target_input=size, max_tokens=mt, rep=rep)
                        w.writerow(row)
                        f.flush()
                        print(f"in={size:<5} max={mt:<5} rep={rep} {row['api']:<13} "
                              f"in_tok={row['input_tokens']} out_tok={row['output_tokens']} "
                              f"total={row['total_s']:.3f}s")

    info = machine_info()
    info["wall_clock_s"] = time.perf_counter() - start
    json.dump(info, open("machine.json", "w"), indent=2)
    print(f"done in {info['wall_clock_s']:.1f}s")


if __name__ == "__main__":
    main()
