"""Refresh a single Spansh system's systems_big row via the public API.

This is the system-level counterpart to spansh_system_ingestor.py (which
refreshes a system's *bodies*). bodies.system_id64 is a foreign key to
systems_big(id64), so a system that EDDN and the nightly galaxy dump never
captured has no parent row, and a bodies refresh cannot insert anything for it.

Run this first to create/refresh the systems_big row, then run the bodies
refresh. It reuses the nightly dump's upsert semantics (imported from
spansh_dump_systems_ingestor) so the merge rules stay in parity: name, coords
and updatetime take the freshest Spansh value; mainstar is preserved via
COALESCE (the /system API does not expose it -- a later galaxy dump fills it).
"""

from __future__ import annotations

import argparse
from typing import Any

import requests
from psycopg import Connection as PGConnection

try:
    from feeders.spansh_dump_systems_ingestor import (
        DB_HOST,
        DB_NAME,
        DB_PASSWORD,
        DB_USER,
        upsert_system,
    )
except ModuleNotFoundError:  # Allow running as a script from repo root or feeders/
    import sys
    from pathlib import Path

    sys.path.append(str(Path(__file__).resolve().parents[1]))
    from feeders.spansh_dump_systems_ingestor import (
        DB_HOST,
        DB_NAME,
        DB_PASSWORD,
        DB_USER,
        upsert_system,
    )

API_BASE = "https://spansh.co.uk/api"


def fetch_json(path: str) -> dict[str, Any]:
    response = requests.get(f"{API_BASE}{path}", timeout=30)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise ValueError("Unexpected response shape from Spansh API")
    return payload


def refresh_system(
    system_id64: int,
    verbose: bool = False,
    connection: PGConnection | None = None,
) -> None:
    """Upsert the systems_big row for ``system_id64`` from the Spansh API.

    The caller may pass an open psycopg connection (the admin action does); when
    omitted a short-lived connection is opened from the dump's DB settings.
    """
    system_payload = fetch_json(f"/system/{system_id64}")
    record = system_payload.get("record") or {}

    name = record.get("name")
    # The /system API returns coordinates as top-level x/y/z scalars (the galaxy
    # dump nests them under "coords"); there is no mainStar field here.
    x = record.get("x")
    y = record.get("y")
    z = record.get("z")
    updated_at = record.get("updated_at")

    if not name:
        raise ValueError(f"Spansh returned no name for system {system_id64}.")
    if x is None or y is None or z is None:
        raise ValueError(
            f"Spansh returned no coordinates for system {system_id64}; "
            "cannot create its systems_big row."
        )

    if verbose:
        print(
            f"Upserting system {system_id64}: name={name!r} "
            f"coords=({x}, {y}, {z}) updated_at={updated_at!r}"
        )

    owns_connection = connection is None
    conn = connection or _connect()
    try:
        with conn.cursor() as cursor:
            upsert_system(
                cursor, system_id64, name, None, x, y, z, updated_at
            )
        conn.commit()
    finally:
        if owns_connection:
            conn.close()


def _connect() -> PGConnection:
    import psycopg

    return psycopg.connect(
        host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Upsert a single system's systems_big row from the Spansh API."
        )
    )
    parser.add_argument("system_id64", type=int, help="System id64 to refresh")
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Print the upserted values",
    )
    args = parser.parse_args()
    refresh_system(args.system_id64, verbose=args.verbose)


if __name__ == "__main__":
    main()
