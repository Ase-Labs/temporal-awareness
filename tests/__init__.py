"""Test-suite defaults: production runtime defaults remain persistent."""

import os

os.environ.setdefault("TA_DB_PATH", ":memory:")
