"""Local LLM integration helpers for Temporal Awareness v4.4.1.

The local LLM is intentionally limited to extraction/explanation. The deterministic
Temporal Engine remains the decision layer.
"""

from .llama_cpp_client import LlamaCppClient, LlamaCppError
from .json_tools import extract_json_object
from .event_normalizer import EventNormalizer
from .granite_event_extractor import GraniteEventExtractor

__all__ = [
    "LlamaCppClient",
    "LlamaCppError",
    "extract_json_object",
    "EventNormalizer",
    "GraniteEventExtractor",
]
