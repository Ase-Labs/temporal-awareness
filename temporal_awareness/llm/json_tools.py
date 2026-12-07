from __future__ import annotations

import json
from typing import Any


def extract_json_object(text: str) -> dict[str, Any]:
    """Extract and parse the first JSON object from an LLM response.

    Handles clean JSON, fenced markdown, and short explanatory prefixes/suffixes.
    It intentionally does not do aggressive repair; invalid JSON should be caught
    by the strict extraction pipeline rather than silently guessed.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError("empty LLM response")
    cleaned = text.strip()
    if cleaned.startswith("```"):
        lines = cleaned.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        cleaned = "\n".join(lines).strip()

    try:
        obj = json.loads(cleaned)
    except json.JSONDecodeError as exc:
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start < 0 or end <= start:
            raise ValueError("LLM response does not contain a JSON object") from exc
        obj = json.loads(cleaned[start:end + 1])
    if not isinstance(obj, dict):
        raise ValueError("LLM response JSON must be an object")
    return obj
