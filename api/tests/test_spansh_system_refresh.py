"""End-to-end coverage for the /bodies/{id64}/spansh-refresh ingestion path."""

from __future__ import annotations

import importlib
import sys
import types
from pathlib import Path

import pytest
from pytest import MonkeyPatch


REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


_UNSET = object()


class _RecordingCursor:
    def __init__(self, connection: "_RecordingConnection") -> None:
        self.statements: list[tuple[str, tuple | None]] = []
        self.closed = False
        self._connection = connection
        # The ingest_system "is this system in systems_big?" precheck runs on
        # its own cursor; flag it so assertions can skip to the body cursor,
        # and answer its fetchone from connection.system_present rather than
        # consuming the shared fetch_results queue (used for ring backfills).
        self.is_precheck = False
        self._precheck_result = _UNSET

    def __enter__(self) -> "_RecordingCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False

    def execute(self, query, params=None) -> None:
        self.statements.append((query, params))
        if "FROM systems_big" in query:
            self.is_precheck = True
            self._precheck_result = (
                (1,) if self._connection.system_present else None
            )

    def fetchone(self):
        if self._precheck_result is not _UNSET:
            result = self._precheck_result
            self._precheck_result = _UNSET
            return result
        queue = self._connection.fetch_results
        return queue.pop(0) if queue else None

    def fetchall(self) -> list[tuple]:
        return []

    def close(self) -> None:
        self.closed = True


class _RecordingConnection:
    def __init__(
        self,
        fetch_results: list[tuple] | None = None,
        system_present: bool = True,
    ) -> None:
        self.cursors: list[_RecordingCursor] = []
        # Shared across all cursors so the precheck cursor appearing first does
        # not steal the ring-backfill fetch results from the body cursor.
        self.fetch_results = list(fetch_results or [])
        self.system_present = system_present

    def cursor(self) -> _RecordingCursor:
        cursor = _RecordingCursor(self)
        self.cursors.append(cursor)
        return cursor

    @property
    def body_cursor(self) -> _RecordingCursor:
        """The session's body cursor: the first non-precheck cursor."""
        for cursor in self.cursors:
            if not cursor.is_precheck:
                return cursor
        return self.cursors[0]

    def commit(self) -> None:  # pragma: no cover - no-op stub
        return None

    def rollback(self) -> None:  # pragma: no cover - no-op stub
        return None

    def close(self) -> None:  # pragma: no cover - no-op stub
        return None


class _DummyTqdm:
    def __enter__(self) -> "_DummyTqdm":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False

    def update(self, *_args, **_kwargs) -> None:  # pragma: no cover
        return None


@pytest.fixture(scope="module")
def ingestor_module():
    monkeypatch = MonkeyPatch()
    fake_psycopg = types.ModuleType("psycopg")
    fake_psycopg.Connection = _RecordingConnection
    fake_psycopg.Cursor = _RecordingCursor
    fake_psycopg.connect = lambda *args, **kwargs: _RecordingConnection()
    monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)

    fake_ijson = types.ModuleType("ijson")
    fake_ijson.items = lambda *args, **kwargs: iter(())
    monkeypatch.setitem(sys.modules, "ijson", fake_ijson)

    fake_dotenv = types.ModuleType("dotenv")
    fake_dotenv.load_dotenv = lambda *args, **kwargs: None
    monkeypatch.setitem(sys.modules, "dotenv", fake_dotenv)

    fake_tqdm = types.ModuleType("tqdm")
    fake_tqdm.tqdm = lambda *args, **kwargs: _DummyTqdm()
    monkeypatch.setitem(sys.modules, "tqdm", fake_tqdm)

    module_name = "feeders.spansh_system_ingestor"
    sys.modules.pop(module_name, None)
    module = importlib.import_module(module_name)
    yield module
    monkeypatch.undo()


STAR_ID64 = 936752375136256322
PLANET_5_ID64 = 936752375136258395
BARYCENTER_ID64 = 900723578117294427
SYSTEM_ID64 = 3652643195227

SYSTEM_PAYLOAD = {
    "record": {
        "id64": SYSTEM_ID64,
        "name": "Col 285 Sector KM-V d2-106",
        "updated_at": "2026-09-28T12:05:11Z",
        "bodies": [
            {
                "id64": STAR_ID64,
                "name": "Col 285 Sector KM-V d2-106",
                "type": "Star",
            },
            {
                "id64": PLANET_5_ID64,
                "name": "Col 285 Sector KM-V d2-106 5",
                "type": "Planet",
                "subtype": "Class III gas giant",
            },
        ],
    }
}

STAR_DETAIL = {
    "record": {
        "id64": STAR_ID64,
        "body_id": 0,
        "name": "Col 285 Sector KM-V d2-106",
        "type": "Star",
        "updated_at": "2026-09-28T12:05:11Z",
    }
}

BARYCENTER_DETAIL = {
    "record": {
        "id64": BARYCENTER_ID64,
        "body_id": 25,
        "name": "Col 285 Sector KM-V d2-106 Barycenter",
        "type": "Barycentre",
        "updated_at": "2026-09-28T12:05:11Z",
    }
}

# Payload captured from https://spansh.co.uk/api/body/936752375136258395
PLANET_5_DETAIL = {
    "record": {
        "id64": PLANET_5_ID64,
        "body_id": 26,
        "name": "Col 285 Sector KM-V d2-106 5",
        "type": "Planet",
        "subtype": "Class III gas giant",
        "terraforming_state": "Not terraformable",
        "parents": [{"type": "Null", "id64": BARYCENTER_ID64}],
        "rings": [
            {
                "inner_radius": 138820000.0,
                "mass": 427150000000.0,
                "name": "Col 285 Sector KM-V d2-106 5 A Ring",
                "outer_radius": 181440000.0,
                "type": "Metallic",
            },
            {
                "inner_radius": 181540000.0,
                "mass": 3654400000000.0,
                "name": "Col 285 Sector KM-V d2-106 5 B Ring",
                "outer_radius": 386910000.0,
                "type": "Metal Rich",
            },
        ],
        "updated_at": "2026-09-28T12:05:11Z",
    }
}


def _seed_lookup_cache(dump_module) -> None:
    dump_module.lookup_cache["body_types"]["Star"] = 1
    dump_module.lookup_cache["body_types"]["Planet"] = 2
    dump_module.lookup_cache["body_types"]["PlanetaryRing"] = 3
    dump_module.lookup_cache["body_types"]["Barycenter"] = 8
    dump_module.lookup_cache["planet_classes"]["Class III gas giant"] = 4
    dump_module.lookup_cache["terraform_states"]["Not terraformable"] = 5
    dump_module.lookup_cache["ring_classes"]["eRingClass_Metallic"] = 6
    dump_module.lookup_cache["ring_classes"]["eRingClass_MetalRich"] = 7


def test_ingest_system_tolerates_parent_body_server_error(
    ingestor_module, monkeypatch
):
    """A "Null" barycenter-reference parent whose /body fetch 500s (its id64 is
    the system id64, which Spansh cannot serve as a body) must be skipped, not
    abort the whole refresh. Regression for a real system (24749025536220)."""
    from requests import HTTPError

    dump_module = importlib.import_module("feeders.spansh_dump_bodies_ingestor")
    _seed_lookup_cache(dump_module)

    lone_star_id64 = 936752375136256999
    system_payload = {
        "record": {
            "id64": SYSTEM_ID64,
            "name": "Test System",
            "updated_at": "2026-09-28T12:05:11Z",
            "bodies": [
                {
                    "id64": lone_star_id64,
                    "name": "Test System A",
                    "type": "Star",
                }
            ],
        }
    }
    star_detail = {
        "record": {
            "id64": lone_star_id64,
            "body_id": 1,
            "name": "Test System A",
            "type": "Star",
            # The primary lists the system id64 itself as a "Null" parent.
            "parents": [{"type": "Null", "id64": SYSTEM_ID64}],
            "updated_at": "2026-09-28T12:05:11Z",
        }
    }
    payloads = {
        f"/system/{SYSTEM_ID64}": system_payload,
        f"/body/{lone_star_id64}": star_detail,
    }
    requested: list[str] = []

    def fake_fetch_json(path: str):
        requested.append(path)
        if path == f"/body/{SYSTEM_ID64}":
            error = HTTPError("500 Server Error")
            error.response = types.SimpleNamespace(status_code=500)
            raise error
        return payloads[path]

    monkeypatch.setattr(ingestor_module, "fetch_json", fake_fetch_json)

    connection = _RecordingConnection()

    # Must not raise despite the parent fetch returning 500.
    ingestor_module.ingest_system(SYSTEM_ID64, connection=connection)

    # The erroring parent was actually attempted, and the primary star still
    # ingested (body_id 1).
    assert f"/body/{SYSTEM_ID64}" in requested
    star_inserts = [
        params
        for query, params in connection.body_cursor.statements
        if "INSERT INTO bodies" in query and params[1] == 1
    ]
    assert star_inserts


def test_ingest_system_aborts_on_primary_body_server_error(
    ingestor_module, monkeypatch
):
    """A non-404 error on a PRIMARY body (one from the system record, not a
    parent) must still abort: those are the point of the refresh, so we do not
    want to silently drop them."""
    from requests import HTTPError

    dump_module = importlib.import_module("feeders.spansh_dump_bodies_ingestor")
    _seed_lookup_cache(dump_module)

    def fake_fetch_json(path: str):
        if path == f"/system/{SYSTEM_ID64}":
            return SYSTEM_PAYLOAD
        error = HTTPError("500 Server Error")
        error.response = types.SimpleNamespace(status_code=500)
        raise error

    monkeypatch.setattr(ingestor_module, "fetch_json", fake_fetch_json)

    connection = _RecordingConnection()

    with pytest.raises(HTTPError):
        ingestor_module.ingest_system(SYSTEM_ID64, connection=connection)


def test_ingest_system_backfills_incomplete_rings(
    ingestor_module, monkeypatch
):
    dump_module = importlib.import_module("feeders.spansh_dump_bodies_ingestor")
    _seed_lookup_cache(dump_module)

    payloads = {
        f"/system/{SYSTEM_ID64}": SYSTEM_PAYLOAD,
        f"/body/{STAR_ID64}": STAR_DETAIL,
        f"/body/{PLANET_5_ID64}": PLANET_5_DETAIL,
        f"/body/{BARYCENTER_ID64}": BARYCENTER_DETAIL,
    }
    monkeypatch.setattr(
        ingestor_module, "fetch_json", lambda path: payloads[path]
    )

    connection = _RecordingConnection(
        fetch_results=[(27, None, None, None, None), (28, None, None, None, None)]
    )

    ingestor_module.ingest_system(SYSTEM_ID64, connection=connection)

    backfills = [
        (query, params)
        for query, params in connection.body_cursor.statements
        if "UPDATE bodies SET" in query and "COALESCE(ring_class_id" in query
    ]
    assert len(backfills) == 2
    (first_query, first_params), (second_query, second_params) = backfills
    assert first_params == [
        6,
        138820000.0,
        181440000.0,
        427150000000.0,
        SYSTEM_ID64,
        27,
    ]
    assert second_params == [
        7,
        181540000.0,
        386910000.0,
        3654400000000.0,
        SYSTEM_ID64,
        28,
    ]


def test_ingest_system_keeps_inferred_rings_when_no_positive_row(
    ingestor_module, monkeypatch
):
    dump_module = importlib.import_module("feeders.spansh_dump_bodies_ingestor")
    _seed_lookup_cache(dump_module)

    payloads = {
        f"/system/{SYSTEM_ID64}": SYSTEM_PAYLOAD,
        f"/body/{STAR_ID64}": STAR_DETAIL,
        f"/body/{PLANET_5_ID64}": PLANET_5_DETAIL,
        f"/body/{BARYCENTER_ID64}": BARYCENTER_DETAIL,
    }
    monkeypatch.setattr(
        ingestor_module, "fetch_json", lambda path: payloads[path]
    )

    connection = _RecordingConnection()

    ingestor_module.ingest_system(SYSTEM_ID64, connection=connection)

    body_cursor = connection.body_cursor
    ring_inserts = [
        params
        for query, params in body_cursor.statements
        if "INSERT INTO bodies" in query and params[1] < 0
    ]
    assert [params[1] for params in ring_inserts] == [
        dump_module.inferred_ring_body_id(26, 1),
        dump_module.inferred_ring_body_id(26, 2),
    ]
    assert not any(
        "COALESCE(ring_class_id" in query
        for query, _params in body_cursor.statements
        if "UPDATE bodies SET" in query
    )


def test_ingest_system_requires_system_row(ingestor_module, monkeypatch):
    """Honesty fix: refreshing bodies for a system absent from systems_big must
    raise a clear error (bodies.system_id64 FKs systems_big) instead of letting
    process_body swallow every FK violation and report a false "ok"."""
    dump_module = importlib.import_module("feeders.spansh_dump_bodies_ingestor")
    _seed_lookup_cache(dump_module)

    def fake_fetch_json(path: str):
        if path == f"/system/{SYSTEM_ID64}":
            return SYSTEM_PAYLOAD
        raise AssertionError(f"should not fetch bodies for a missing system: {path}")

    monkeypatch.setattr(ingestor_module, "fetch_json", fake_fetch_json)

    connection = _RecordingConnection(system_present=False)

    with pytest.raises(ValueError, match="not in the database"):
        ingestor_module.ingest_system(SYSTEM_ID64, connection=connection)

    # Nothing was written: no body upserts were even attempted.
    assert not any(
        "INSERT INTO bodies" in query
        for cursor in connection.cursors
        for query, _params in cursor.statements
    )


# --- system-level refresh (systems_big row) -------------------------------

SYSTEM_RECORD_PAYLOAD = {
    "record": {
        "id64": SYSTEM_ID64,
        "name": "Col 285 Sector KM-V d2-106",
        # The /system API returns coordinates as top-level x/y/z scalars.
        "x": 123.4,
        "y": -56.7,
        "z": 890.1,
        "updated_at": "2026-09-28T12:05:11Z",
    }
}


@pytest.fixture
def system_refresh_module(ingestor_module):
    # Depends on ingestor_module so the shared sys.modules mocks (dotenv etc.)
    # are installed before importing the system refresh tool.
    return importlib.import_module("feeders.spansh_system_refresh")


def test_refresh_system_upserts_systems_big_row(
    system_refresh_module, monkeypatch
):
    monkeypatch.setattr(
        system_refresh_module, "fetch_json", lambda path: SYSTEM_RECORD_PAYLOAD
    )

    connection = _RecordingConnection()
    system_refresh_module.refresh_system(SYSTEM_ID64, connection=connection)

    upserts = [
        (query, params)
        for cursor in connection.cursors
        for query, params in cursor.statements
        if "INSERT INTO systems_big" in query
    ]
    assert len(upserts) == 1
    query, params = upserts[0]
    # Shared merge semantics from spansh_dump_systems_ingestor.
    assert "ST_SetSRID(ST_MakePoint" in query
    assert "COALESCE(EXCLUDED.mainstar" in query
    # mainstar is None (the /system API cannot supply it); coords from x/y/z.
    assert params == (
        SYSTEM_ID64,
        "Col 285 Sector KM-V d2-106",
        None,
        123.4,
        -56.7,
        890.1,
        "2026-09-28T12:05:11Z",
    )


def test_refresh_system_requires_coordinates(
    system_refresh_module, monkeypatch
):
    payload = {
        "record": {
            "id64": SYSTEM_ID64,
            "name": "Col 285 Sector KM-V d2-106",
            "updated_at": "2026-09-28T12:05:11Z",
        }
    }
    monkeypatch.setattr(
        system_refresh_module, "fetch_json", lambda path: payload
    )

    connection = _RecordingConnection()
    with pytest.raises(ValueError, match="no coordinates"):
        system_refresh_module.refresh_system(
            SYSTEM_ID64, connection=connection
        )

    assert not any(
        "INSERT INTO systems_big" in query
        for cursor in connection.cursors
        for query, _params in cursor.statements
    )


def test_refresh_system_requires_name(system_refresh_module, monkeypatch):
    payload = {
        "record": {
            "id64": SYSTEM_ID64,
            "x": 1.0,
            "y": 2.0,
            "z": 3.0,
            "updated_at": "2026-09-28T12:05:11Z",
        }
    }
    monkeypatch.setattr(
        system_refresh_module, "fetch_json", lambda path: payload
    )

    connection = _RecordingConnection()
    with pytest.raises(ValueError, match="no name"):
        system_refresh_module.refresh_system(
            SYSTEM_ID64, connection=connection
        )
