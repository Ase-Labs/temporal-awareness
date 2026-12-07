from __future__ import annotations

import json
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any


class LlamaCppError(RuntimeError):
    """Raised when the local llama.cpp server cannot complete a request."""


@dataclass
class LlamaCppClient:
    """Small OpenAI-compatible client for llama.cpp's llama-server.

    It uses only Python's standard library so the MVP stays dependency-light.
    PowerShell 5.1 can hit UTF-8 issues; this client always sends explicit
    UTF-8 bytes with `application/json; charset=utf-8`.
    """

    base_url: str = "http://127.0.0.1:8080/v1"
    model: str = "local"
    timeout_s: int = 120
    temperature: float = 0.0
    max_tokens: int = 700

    def __post_init__(self) -> None:
        self.base_url = self.normalize_base_url(self.base_url)

    @property
    def normalized_base_url(self) -> str:
        return self.base_url

    @staticmethod
    def normalize_base_url(base_url: str) -> str:
        # Accept both http://host:port and http://host:port/v1. llama-server's
        # OpenAI-compatible endpoints live below /v1.
        base = (base_url or "http://127.0.0.1:8080").rstrip("/")
        if base.endswith("/v1"):
            return base
        return base + "/v1"

    def chat(self, messages: list[dict[str, str]], **overrides: Any) -> str:
        payload = {
            "model": overrides.get("model", self.model),
            "messages": messages,
            "temperature": overrides.get("temperature", self.temperature),
            "max_tokens": overrides.get("max_tokens", self.max_tokens),
        }
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        url = self.base_url.rstrip("/") + "/chat/completions"
        request = urllib.request.Request(
            url,
            data=data,
            method="POST",
            headers={"Content-Type": "application/json; charset=utf-8"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:
                raw = response.read().decode("utf-8")
        except urllib.error.URLError as exc:  # pragma: no cover - depends on live local server
            raise LlamaCppError(f"llama.cpp request failed: {exc}") from exc
        try:
            obj = json.loads(raw)
            return obj["choices"][0]["message"]["content"]
        except Exception as exc:
            raise LlamaCppError(f"unexpected llama.cpp response: {raw[:500]}") from exc

    def generate(self, prompt: str) -> str:
        return self.chat([
            {"role": "system", "content": "You are a precise assistant."},
            {"role": "user", "content": prompt},
        ])

    def models(self) -> dict[str, Any]:
        url = self.base_url.rstrip("/") + "/models"
        request = urllib.request.Request(url, method="GET")
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.URLError as exc:  # pragma: no cover - depends on live local server
            raise LlamaCppError(f"llama.cpp models request failed: {exc}") from exc

    def health(self) -> dict[str, Any]:
        models = self.models()
        return {"reachable": True, "base_url": self.base_url, "model_count": len(models.get("data", []))}
