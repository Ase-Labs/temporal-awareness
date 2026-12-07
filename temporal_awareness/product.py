"""Central Ase Labs product metadata for this release edition."""

from __future__ import annotations

from typing import Final

from .version import VERSION

PRODUCT_NAME: Final = "Temporal Awareness"
DISPLAY_NAME: Final = "Ase Labs Temporal Awareness"
PUBLISHER: Final = "Ase Labs"
COPYRIGHT_HOLDER: Final = "Ahmet Ase"
PRODUCT_CATEGORY: Final = "Temporal Incident Intelligence"
TAGLINE: Final = "Reconstruct what was actually known at an exact point in time."
EDITION: Final = "Public Demo"
EDITION_ID: Final = "public-demo"
LICENSE_NAME: Final = "PolyForm Noncommercial License 1.0.0"
DISTRIBUTION: Final = "Source-available public demonstration"


def product_manifest() -> dict[str, str]:
    """Return stable, non-secret product metadata for UI and integration clients."""
    return {
        "product": PRODUCT_NAME,
        "display_name": DISPLAY_NAME,
        "publisher": PUBLISHER,
        "copyright_holder": COPYRIGHT_HOLDER,
        "category": PRODUCT_CATEGORY,
        "tagline": TAGLINE,
        "edition": EDITION,
        "edition_id": EDITION_ID,
        "version": VERSION,
        "license": LICENSE_NAME,
        "distribution": DISTRIBUTION,
    }
