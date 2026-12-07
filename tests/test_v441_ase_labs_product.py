from __future__ import annotations

import json
import os
import subprocess
import sys

from fastapi.testclient import TestClient

from temporal_awareness.api import create_app
from temporal_awareness.product import DISPLAY_NAME, EDITION, EDITION_ID, PUBLISHER, product_manifest
from temporal_awareness.version import VERSION


def test_ase_labs_product_manifest_is_consistent():
    payload = product_manifest()
    assert DISPLAY_NAME == "Ase Labs Temporal Awareness"
    assert PUBLISHER == "Ase Labs"
    assert EDITION == 'Public Demo'
    assert EDITION_ID == 'public-demo'
    assert payload["version"] == VERSION == "4.4.1"
    assert payload["display_name"] == DISPLAY_NAME


def test_about_and_health_expose_public_product_identity_even_with_api_key(monkeypatch):
    monkeypatch.setenv("TA_API_KEY", "synthetic-test-key-123456789")
    monkeypatch.setenv("TA_REQUIRE_API_KEY", "1")
    with TestClient(create_app(":memory:")) as client:
        about = client.get("/about")
        assert about.status_code == 200
        assert about.json()["publisher"] == "Ase Labs"
        assert about.json()["edition_id"] == 'public-demo'
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["product"] == DISPLAY_NAME
        assert health.json()["edition"] == EDITION


def test_dashboard_and_cli_are_ase_labs_branded():
    with TestClient(create_app(":memory:")) as client:
        html = client.get("/dashboard").text
    assert "Ase Labs" in html
    assert "Temporal Awareness v4.4.1" in html
    proc = subprocess.run(
        [sys.executable, "-m", "temporal_awareness.cli", "about", "--json"],
        check=True,
        text=True,
        capture_output=True,
        env=os.environ.copy(),
    )
    payload = json.loads(proc.stdout)
    assert payload["publisher"] == "Ase Labs"
    assert payload["edition_id"] == 'public-demo'
