"""Deterministic offline fixture. No external inference and no charges."""

from fastapi import FastAPI

app = FastAPI()


@app.post("/v1/chat/completions")
def complete(body: dict):
    prompt = body["messages"][0]["content"]
    output = ("摘要示例：" + prompt.partition("\n")[2]).encode()[: body["max_tokens"]].decode(errors="ignore")
    return {
        "model": body["model"],
        "choices": [{"message": {"content": output}}],
        "usage": {"prompt_tokens": len(prompt.encode()), "completion_tokens": len(output.encode())},
    }
