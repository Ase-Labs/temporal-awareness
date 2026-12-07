from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass, asdict, field
from typing import Any


EMAIL_RE = re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.IGNORECASE)
IPV4_RE = re.compile(r"\b(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\b")
TOKEN_RE = re.compile(r"\b(?:token|api[_-]?key|secret|password|session|cookie|jwt)\s*[:=]\s*['\"]?([A-Za-z0-9_\-\.]{8,})['\"]?", re.IGNORECASE)
BEARER_RE = re.compile(r"\bBearer\s+[A-Za-z0-9_\-\.]{10,}\b", re.IGNORECASE)
IPV6_RE = re.compile(r"\b[A-F0-9]{1,4}(?::[A-F0-9]{0,4}){2,7}\b", re.IGNORECASE)
UUID_RE = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\b", re.IGNORECASE)
JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b")
URL_SECRET_RE = re.compile(r"([?&](?:token|api_key|apikey|secret|password|session|jwt)=)([^&\s]+)", re.IGNORECASE)


@dataclass
class RedactionResult:
    text: str
    redactions: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class PIIRedactor:
    """Small deterministic PII redactor for pilot data.

    v2.6 intentionally keeps this conservative and transparent.  It does not
    claim full DLP coverage; it removes common identifiers before incident
    timelines are exported or sent to optional local LLM extraction.
    """

    def redact_text(self, text: str) -> RedactionResult:
        counts = {"email": 0, "ipv4": 0, "ipv6": 0, "uuid": 0, "secret": 0, "bearer": 0, "jwt": 0, "url_secret": 0}

        def count_sub(pattern: re.Pattern[str], repl: str, key: str, value: str) -> str:
            new_value, n = pattern.subn(repl, value)
            counts[key] += n
            return new_value

        out = str(text)
        out = count_sub(EMAIL_RE, "[REDACTED_EMAIL]", "email", out)
        out = count_sub(IPV4_RE, "[REDACTED_IP]", "ipv4", out)
        out = count_sub(IPV6_RE, "[REDACTED_IPV6]", "ipv6", out)
        out = count_sub(UUID_RE, "[REDACTED_UUID]", "uuid", out)
        out = count_sub(BEARER_RE, "Bearer [REDACTED_TOKEN]", "bearer", out)
        out = count_sub(JWT_RE, "[REDACTED_JWT]", "jwt", out)
        out, url_n = URL_SECRET_RE.subn(lambda m: m.group(1) + "[REDACTED_SECRET]", out)
        counts["url_secret"] += url_n
        # Preserve key names but redact values for secrets.
        def secret_repl(match: re.Match[str]) -> str:
            prefix = match.group(0).split(match.group(1), 1)[0]
            return prefix + "[REDACTED_SECRET]"
        out, n = TOKEN_RE.subn(secret_repl, out)
        counts["secret"] += n
        return RedactionResult(text=out, redactions={k: v for k, v in counts.items() if v})

    def redact_payload(self, payload: Any) -> Any:
        if isinstance(payload, str):
            return self.redact_text(payload).text
        if isinstance(payload, list):
            return [self.redact_payload(x) for x in payload]
        if isinstance(payload, dict):
            return {k: self.redact_payload(v) for k, v in payload.items()}
        return payload


class FixedWindowRateLimiter:
    """Dependency-free fixed-window limiter used by the optional API layer."""

    def __init__(self, max_requests: int = 120, window_seconds: int = 60) -> None:
        if max_requests <= 0:
            raise ValueError("max_requests must be positive")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        self.max_requests = int(max_requests)
        self.window_seconds = int(window_seconds)
        self._buckets: dict[str, tuple[float, int]] = {}

    def allow(self, key: str, now: float | None = None) -> bool:
        now = time.time() if now is None else float(now)
        window_start, count = self._buckets.get(key, (now, 0))
        if now - window_start >= self.window_seconds:
            self._buckets[key] = (now, 1)
            return True
        if count >= self.max_requests:
            return False
        self._buckets[key] = (window_start, count + 1)
        return True


def stable_hash(value: Any) -> str:
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, default=str).encode("utf-8")
    return hashlib.sha256(data).hexdigest()[:16]
