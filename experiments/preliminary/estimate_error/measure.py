"""How far off is the gateway's prompt estimate (characters / 4) from what the model counts?

Sends single-message chat requests of different kinds of text and lengths to Ollama
(qwen2.5:0.5b), reads usage.prompt_tokens, and compares it with ceil(chars / 4), the
estimate in estimate/estimate.go. Writes results.csv next to this script and prints a summary.

    ollama serve   # in another terminal, with qwen2.5:0.5b pulled
    python3 measure.py
"""
import csv, math, os, statistics
import requests

HOST = "http://localhost:11434"
MODEL = "qwen2.5:0.5b"
LENGTHS = [50, 200, 1000, 4000]  # characters of message text

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))

PROSE = (
    "The gateway sits between the clients and the model servers. Every request carries a "
    "tenant header, and each tenant has a budget of tokens per minute. Before a request is "
    "sent on, the gateway guesses how many tokens it will use and sets that amount aside. "
    "When the answer has finished streaming, the real count comes back and the difference is "
    "returned or charged. Most answers are much shorter than the limit, so most of what is set "
    "aside comes back a few seconds later. "
)
CHINESE = (
    "网关位于客户端和模型服务器之间。每个请求都带有租户标识，每个租户每分钟有固定的令牌额度。"
    "请求转发之前，网关先估计它会用多少令牌，并预留这部分额度。回答流式返回结束后，真实用量随之返回，"
    "多退少补。大多数回答比上限短得多，所以预留的大部分额度几秒钟后就会退回。"
)
CHAT = "hi, can you help me with this? what does this error mean and how do I fix it? thanks! "


def code_text():
    with open(os.path.join(REPO, "gateway", "proxy.go"), encoding="utf-8") as f:
        return f.read()


def json_text():
    rows = [{"id": i, "tenant": f"tenant-{i % 3}", "tokens": 100 + 7 * i, "ok": i % 4 != 0}
            for i in range(200)]
    import json
    return json.dumps(rows)


KINDS = {"prose": PROSE, "code": code_text(), "json": json_text(), "chinese": CHINESE, "chat": CHAT}


def sized(text, n):
    """The first n characters of text, repeating it if it is shorter."""
    return (text * (n // len(text) + 1))[:n]


def prompt_tokens(content):
    body = {"model": MODEL, "messages": [{"role": "user", "content": content}],
            "max_tokens": 1, "temperature": 0}
    r = requests.post(f"{HOST}/v1/chat/completions", json=body, timeout=120)
    r.raise_for_status()
    return r.json()["usage"]["prompt_tokens"]


def main():
    overhead = prompt_tokens("")  # the chat template alone
    rows = []
    for kind, text in KINDS.items():
        for n in LENGTHS:
            content = sized(text, n)
            est = math.ceil(len(content) / 4)
            real = prompt_tokens(content)
            rows.append({"kind": kind, "chars": len(content), "estimate": est, "prompt_tokens": real,
                         "template": overhead, "content_tokens": real - overhead,
                         "chars_per_token": round(len(content) / (real - overhead), 3)})

    with open(os.path.join(HERE, "results.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    print(f"chat template alone (empty message): {overhead} prompt tokens\n")
    print(f"{'kind':8} {'chars':>6} {'est':>5} {'real':>5} {'est/real':>8} {'est+tmpl/real':>13} {'chars/tok':>9}")
    for r in rows:
        print(f"{r['kind']:8} {r['chars']:>6} {r['estimate']:>5} {r['prompt_tokens']:>5} "
              f"{r['estimate'] / r['prompt_tokens']:>8.2f} "
              f"{(r['estimate'] + overhead) / r['prompt_tokens']:>13.2f} {r['chars_per_token']:>9}")
    print()
    for kind in KINDS:
        cpt = [r["chars_per_token"] for r in rows if r["kind"] == kind and r["chars"] >= 1000]
        print(f"{kind:8} chars per content token (>= 1000 chars): {statistics.mean(cpt):.2f}")


if __name__ == "__main__":
    main()
