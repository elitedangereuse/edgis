import os
import pathlib
import sys
import types
from decimal import Decimal
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient
import pytest

# Ensure repository root is on sys.path so `api` package imports work when pytest runs from /api
REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from api import systems

client = TestClient(systems.app)


class _CursorStub:
    def __init__(self, *, rows=None, first=None, description=None):
        self.rows = rows or []
        self.first = first
        self.description = description
        self.executed = []
        self.closed = False

    def execute(self, query, params=None):
        self.executed.append((query, params))

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        return self.first

    def close(self):
        self.closed = True


class _ConnStub:
    def __init__(self, cursor):
        self.cursor_instance = cursor
        self.closed = False
        self.rollback_calls = 0

    def cursor(self):
        return self.cursor_instance

    def rollback(self):
        self.rollback_calls += 1

    def close(self):
        self.closed = True


def _patch_db(monkeypatch, *, rows=None, first=None, description=None):
    cursor = _CursorStub(rows=rows, first=first, description=description)
    conn = _ConnStub(cursor)
    monkeypatch.setattr(systems.psycopg, "connect", lambda **kwargs: conn)
    return cursor


@pytest.fixture
def anyio_backend():
    """Force AnyIO-based tests to run under asyncio backend only."""
    return "asyncio"


@pytest.fixture(autouse=True)
def reset_db_pool():
    systems._reset_db_pool_for_testing()
    yield
    systems._reset_db_pool_for_testing()


def test_get_neighbors_negative_radius():
    response = client.get(
        "/neighbors",
        params={"x": 0, "y": 0, "z": 0, "radius": -1},
    )
    assert response.status_code == 400
    assert response.json() == {"error": "Radius must be positive"}


def test_system_map_returns_sparse_stations_and_allegiance(monkeypatch):
    expected = {
        "system": {"id64": 42, "name": "Example", "allegiance": "Alliance"},
        "bodies": [{"system_id64": 42, "body_id": 1, "body_name": "Example A"}],
        "stations": [
            {
                "market_id": 3700005632,
                "name": "FC Example",
                "station_type": "FleetCarrier",
                "body_id": 1,
                "parents": [{"Planet": 1}],
            }
        ],
    }
    monkeypatch.setattr(
        systems, "fetch_system_map_from_db", lambda *_args, **_kwargs: expected
    )

    response = client.get("/system-map", params={"name_or_id": "Example"})

    assert response.status_code == 200
    assert response.json() == expected


def test_fetch_system_map_includes_station_parents(monkeypatch):
    station_columns = [
        "market_id",
        "system_id64",
        "body_id",
        "body_name",
        "parents",
        "name",
    ]
    cursor = _patch_db(
        monkeypatch,
        first=(42, "Example", "Alliance"),
        rows=[
            (
                128666762,
                42,
                69,
                "Jameson Memorial",
                [{"Planet": 14}, {"Star": 1}],
                "Jameson Memorial",
            )
        ],
        description=[(column,) for column in station_columns],
    )
    monkeypatch.setattr(
        systems,
        "fetch_bodies_from_db",
        lambda *_args, **_kwargs: [{"system_id64": 42, "body_id": 14}],
    )

    result = systems.fetch_system_map_from_db("Example")

    assert result["stations"][0]["parents"] == [{"Planet": 14}, {"Star": 1}]
    assert "parents" in cursor.executed[1][0]


# --- Station Hunt consensus (docs/station-hunt.md) --------------------------


def test_confidence_grade_levels():
    q = systems._STATION_HUNT_QUORUM
    assert systems._confidence_grade(False, False, 0, 0) == 1
    assert systems._confidence_grade(False, False, 0, 2) == 2
    assert systems._confidence_grade(True, False, q, q) == 3
    assert systems._confidence_grade(True, False, 2 * q, 2 * q) == 4
    assert systems._confidence_grade(True, True, q, q) == 5


def test_recompute_confirms_clear_plurality():
    # one parent with weight >= quorum and no rival -> INSERT a confirmed row
    cur = _CursorStub(first=None, rows=[(14, systems._STATION_HUNT_QUORUM)])
    systems._recompute_station_confirmed(cur, 999)
    sql = " ".join(q for q, _ in cur.executed)
    assert "INSERT INTO station_parent_confirmed" in sql
    assert "DELETE FROM station_parent_confirmed" not in sql


def test_recompute_below_quorum_clears():
    cur = _CursorStub(first=None, rows=[(14, systems._STATION_HUNT_QUORUM - 1)])
    systems._recompute_station_confirmed(cur, 999)
    sql = " ".join(q for q, _ in cur.executed)
    assert "DELETE FROM station_parent_confirmed" in sql
    assert "INSERT INTO station_parent_confirmed" not in sql


def test_recompute_tie_has_no_clear_plurality():
    # equal leaders: winner must STRICTLY beat the runner-up, so no confirm
    w = systems._STATION_HUNT_QUORUM
    cur = _CursorStub(first=None, rows=[(14, w), (7, w)])
    systems._recompute_station_confirmed(cur, 999)
    sql = " ".join(q for q, _ in cur.executed)
    assert "DELETE FROM station_parent_confirmed" in sql
    assert "INSERT INTO station_parent_confirmed" not in sql


def test_recompute_leaves_locked_row_untouched():
    cur = _CursorStub(first=(True,), rows=[(14, 99)])
    systems._recompute_station_confirmed(cur, 999)
    assert len(cur.executed) == 1
    assert "SELECT locked" in cur.executed[0][0]


def test_read_consensus_unconfirmed_reports_tally():
    cur = _CursorStub(first=None, rows=[(14, 2)])
    out = systems._read_station_consensus(cur, 999)
    assert out["confirmed"] is False
    assert out["grade"] == 2
    assert out["tally"] == [{"parent_body_id": 14, "weight": 2}]


def test_read_consensus_confirmed_locked():
    cur = _CursorStub(first=(14, 2 * systems._STATION_HUNT_QUORUM, 0, True),
                      rows=[(14, 2 * systems._STATION_HUNT_QUORUM)])
    out = systems._read_station_consensus(cur, 999)
    assert out["confirmed"] is True
    assert out["parent_body_id"] == 14
    assert out["locked"] is True
    assert out["grade"] == 5


def test_cmdr_submissions_sync_maps_medal_state(monkeypatch):
    import datetime as _dt

    ts = _dt.datetime(2026, 12, 19, 12, 0, tzinfo=_dt.timezone.utc)
    # columns: market_id, station_name, station_type, system_id64, system_name,
    #          proposed_parent_body_id, created_at, confirmed_parent_body_id, locked
    rows = [
        (111, "Jameson Memorial", "Ocellus", 1234, "Shinrarta", 5, ts, 5, True),   # confirmed + matches -> confirmed
        (222, "Watson Station", "Coriolis", 1234, "Shinrarta", 3, ts, 3, False),   # confirmed + matches (lock no longer required) -> confirmed
        (333, "Lone Outpost", "Orbis", 1234, "Shinrarta", 7, ts, None, False),     # no confirmed row -> unconfirmed
        (444, "Wrong Guess", "Outpost", 1234, "Shinrarta", 9, ts, 2, True),        # confirmed but guess lost -> unconfirmed
    ]
    _patch_db(monkeypatch, rows=rows)
    out = systems._station_hunt_cmdr_submissions_sync("CMDR Test", 500)
    assert [r["market_id"] for r in out] == [111, 222, 333, 444]
    assert [r["state"] for r in out] == [
        "confirmed", "confirmed", "unconfirmed", "unconfirmed"
    ]
    assert out[0]["matches_confirmed"] is True and out[0]["confirmed"] is True
    assert out[2]["confirmed"] is False
    assert out[3]["matches_confirmed"] is False  # confirmed, but a different parent won
    assert out[0]["created_at"] == ts.isoformat()


def test_cmdr_submissions_endpoint_requires_cmdr():
    response = client.get("/station-hunt/cmdr-submissions", params={"cmdr": "  "})
    assert response.status_code == 400


def test_get_neighbors_radius_too_large():
    response = client.get(
        "/neighbors",
        params={
            "x": 0,
            "y": 0,
            "z": 0,
            "radius": systems.NEIGHBORS_MAX_RADIUS + 1,
        },
    )
    assert response.status_code == 400
    assert "Radius too large" in response.json()["error"]


@pytest.mark.parametrize(
    "expected",
    [
        {
            "id64": 42,
            "name": "Test System",
            "mainstar": "G",
            "coords": {"x": 1.0, "y": 2.0, "z": 3.0},
            "distance": 0.5,
        }
    ],
)
def test_get_neighbors_success(monkeypatch, expected):
    async def fake_fetch_neighbors_from_db(
        x,
        y,
        z,
        radius,
        limit,
        atmosphere_gas=None,
        material=None,
        include_facets=False,
    ):
        return [expected]

    monkeypatch.setattr(
        systems, "fetch_neighbors_from_db", fake_fetch_neighbors_from_db
    )
    # The density admission probe (DoS guard) runs before the fetch: stub it
    # off the real DB.
    monkeypatch.setattr(
        systems, "_neighbors_density_probe_sync", lambda *a: 0
    )

    response = client.get(
        "/neighbors",
        params={"x": 10, "y": -2, "z": 5, "radius": 25},
    )
    assert response.status_code == 200
    assert response.json() == [expected]


def test_get_neighbors_cursor_requires_page_size():
    response = client.get(
        "/neighbors",
        params={
            "x": 10,
            "y": -2,
            "z": 5,
            "radius": 25,
            "cursor": "abc",
        },
    )
    assert response.status_code == 400
    assert response.json() == {"error": "cursor requires page_size"}


def test_get_neighbors_paged_success(monkeypatch):
    async def fake_fetch_neighbors_seeded_page_from_db(
        x,
        y,
        z,
        radius,
        page_size,
        atmosphere_gas=None,
        material=None,
        include_facets=False,
    ):
        assert page_size == 100
        return {
            "items": [
                {
                    "id64": 42,
                    "name": "Test System",
                    "mainstar": "G",
                    "coords": {"x": 1.0, "y": 2.0, "z": 3.0},
                    "distance": 0.5,
                }
            ],
            "has_more": True,
            "next_cursor": "cursor-1",
        }

    monkeypatch.setattr(
        systems,
        "fetch_neighbors_seeded_page_from_db",
        fake_fetch_neighbors_seeded_page_from_db,
    )
    monkeypatch.setattr(
        systems, "_neighbors_density_probe_sync", lambda *a: 0
    )

    response = client.get(
        "/neighbors",
        params={"x": 10, "y": -2, "z": 5, "radius": 25, "page_size": 100},
    )
    assert response.status_code == 200
    assert response.json()["has_more"] is True
    assert response.json()["next_cursor"] == "cursor-1"


def test_get_neighbors_forwards_optional_filters(monkeypatch):
    captured = {}

    async def fake_fetch_neighbors_from_db(
        x,
        y,
        z,
        radius,
        limit,
        atmosphere_gas=None,
        material=None,
        include_facets=False,
    ):
        captured["atmosphere_gas"] = atmosphere_gas
        captured["material"] = material
        return []

    monkeypatch.setattr(
        systems, "fetch_neighbors_from_db", fake_fetch_neighbors_from_db
    )
    monkeypatch.setattr(
        systems, "_neighbors_density_probe_sync", lambda *a: 0
    )

    response = client.get(
        "/neighbors",
        params={
            "x": 10,
            "y": -2,
            "z": 5,
            "radius": 25,
            "atmosphere_gas": " Argon ",
            "material": " Selenium ",
        },
    )
    assert response.status_code == 200
    assert captured == {
        "atmosphere_gas": "Argon",
        "material": "Selenium",
    }


def test_neighbors_seeded_radii_for_request():
    assert systems._neighbors_seeded_radii_for_request(12.0) == [12.0]
    assert systems._neighbors_seeded_radii_for_request(50.0) == [20.0, 50.0]
    assert systems._neighbors_seeded_radii_for_request(200.0) == [
        20.0,
        50.0,
        100.0,
        200.0,
    ]


def test_neighbors_cursor_roundtrip():
    encoded = systems._encode_neighbors_cursor(
        {"distance": 12.5, "name": "Sol", "id64": 42}
    )
    decoded = systems._decode_neighbors_cursor(encoded)
    assert decoded == (12.5, "Sol", 42)


class TestSystem:
    id64 = 9469999523369
    name = "Swoilz GG-B b5-4"
    mainstar = "null"
    position = (225.0, -235.0, 325.0)


class TestSystem2:
    id64 = 98765
    name = "Odotls EG-Y f0"
    mainstar = "null"
    position = (-49825.0, -33145.0, -5705.0)


@pytest.fixture
def patch_prediction(monkeypatch):
    monkeypatch.setattr(
        systems.system,
        "from_name",
        lambda name, *args, **kwargs: TestSystem(),
    )
    monkeypatch.setattr(
        systems.system,
        "from_id64",
        lambda value, *args, **kwargs: TestSystem2(),
    )


def test_coords_predict_success(patch_prediction):
    response = client.get("/coords/predict", params={"q": "Swoilz GG-B b5-4"})
    assert response.status_code == 200
    body = response.json()
    assert body["prediction"] is True
    assert body["coords"] == {"x": 225.0, "y": -235.0, "z": 325.0}


def test_coords_predict_numeric_uses_id64(monkeypatch):
    calls = {}

    def fake_from_id64(value, *args, **kwargs):
        calls["value"] = value
        return TestSystem2()

    monkeypatch.setattr(
        systems.system,
        "from_id64",
        fake_from_id64,
    )
    monkeypatch.setattr(
        systems.system,
        "from_name",
        lambda *args, **kwargs: None,
    )

    response = client.get("/coords/predict", params={"q": "98765"})
    assert response.status_code == 200
    assert calls["value"] == 98765
    body = response.json()
    assert body["prediction"] is True
    assert body["name"] == "Odotls EG-Y f0"


def test_coords_lookup_not_found(monkeypatch):
    async def fake_fetch_system_from_db(name_or_id):
        return None

    monkeypatch.setattr(
        systems, "fetch_system_from_db", fake_fetch_system_from_db
    )

    response = client.get("/coords", params={"q": "Kubeo"})
    assert response.status_code == 404
    assert response.json() == {"error": "System not found"}


def test_coords_lookup_success(monkeypatch):
    async def fake_fetch_system_from_db(name_or_id):
        return {
            "id64": 1109989017963,
            "name": "Alioth",
            "mainstar": "A",
            "coords": {"x": -33.65625, "y": 72.46875, "z": -20.65625},
        }

    monkeypatch.setattr(
        systems, "fetch_system_from_db", fake_fetch_system_from_db
    )

    response = client.get("/coords", params={"q": "Alioth"})
    assert response.status_code == 200
    assert response.json()["name"] == "Alioth"


def test_apply_mode_scaling_no_mode():
    import math

    sample = [{"radius": 2000, "gravity": 9.807}]
    result = systems._apply_mode_scaling(
        [body.copy() for body in sample], None
    )
    assert result[0]["radius"] == 2000
    assert math.isclose(
        result[0]["gravity"], 9.807, rel_tol=1e-09, abs_tol=1e-09
    )


def test_format_neutron_result_handles_decimal():
    payload = systems._format_neutron_result(
        (
            22712681061,
            "PSR J1752-2806",
            "Neutron Star",
            "POINT Z (1 2 3)",
            Decimal("253.3051924217356"),
        )
    )
    assert payload == {
        "neutron_id64": 22712681061,
        "neutron_name": "PSR J1752-2806",
        "distance_ly": pytest.approx(253.3051924217356),
        "coords": {"x": 1.0, "y": 2.0, "z": 3.0},
    }


@pytest.mark.anyio
async def test_fetch_nearest_neutron_star_hits_db(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[
            (
                22712681061,
                "PSR J1752-2806",
                "Neutron Star",
                "POINT Z (1 2 3)",
                Decimal("253.3051924217356"),
            )
        ],
    )

    result = await systems.fetch_nearest_neutron_star.__wrapped__("HIP 87621")

    assert result[0]["neutron_name"] == "PSR J1752-2806"
    assert cursor.executed
    query, params = cursor.executed[0]
    assert "nearest_neutron_star" in query
    assert params == ("HIP 87621",)


@pytest.mark.anyio
async def test_fetch_nearest_neutron_star_at_coords_hits_db(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[
            (
                123456,
                "Test Pulsar",
                "Neutron Star",
                "POINT Z (10 11 12)",
                Decimal("10.5"),
            )
        ],
    )

    result = await systems.fetch_nearest_neutron_star_at_coords.__wrapped__(
        -10.0, 5.0, 42.0
    )

    assert result[0]["neutron_id64"] == 123456
    query, params = cursor.executed[0]
    assert "nearest_neutron_star_at_coords" in query
    assert params == (-10.0, 5.0, 42.0)


@pytest.mark.anyio
async def test_fetch_total_systems_from_db_hits_db(monkeypatch):
    cursor = _patch_db(monkeypatch, first=(123456789,))

    total = await systems.fetch_total_systems_from_db.__wrapped__()

    assert total == 123456789
    query, params = cursor.executed[0]
    assert "reltuples" in query.lower()
    assert params is None


def test_manual_name_suggestions(monkeypatch):
    monkeypatch.setattr(
        systems,
        "_load_manual_system_names",
        lambda: (
            ["sol", "solitude", "wolf 359"],
            ["Sol", "Solitude", "Wolf 359"],
        ),
    )

    assert systems._manual_name_suggestions("so", 5) == ["Sol", "Solitude"]
    assert systems._manual_name_suggestions("wolf", 5) == ["Wolf 359"]


def test_load_manual_system_names_uses_cache(monkeypatch):
    pkg = types.ModuleType("edtslib")
    id_module = types.ModuleType("edtslib.id64data")
    id_module.known_systems = {"sol": 1, "wolf 359": 2}

    pg_module = types.ModuleType("edtslib.pgnames")
    pg_module.get_canonical_name = lambda name: name.title()
    pkg.id64data = id_module
    pkg.pgnames = pg_module

    monkeypatch.setitem(sys.modules, "edtslib", pkg)
    monkeypatch.setitem(sys.modules, "edtslib.id64data", id_module)
    monkeypatch.setitem(sys.modules, "edtslib.pgnames", pg_module)
    monkeypatch.setattr(
        systems, "_MANUAL_AUTOCOMPLETE_CACHE", None, raising=False
    )

    lowers, canonicals = systems._load_manual_system_names()

    assert lowers == ["sol", "wolf 359"]
    assert canonicals == ["Sol", "Wolf 359"]

    # Modify the source data and ensure cached copy is reused
    id_module.known_systems["new place"] = 3
    cached = systems._load_manual_system_names()
    assert cached == (lowers, canonicals)


def test_nearest_neutron_star_endpoint_success(monkeypatch):
    async def fake_fetch(system_name):
        assert system_name == "HIP 87621"
        return [{
            "neutron_id64": 222,
            "neutron_name": "PSR",
            "distance_ly": 12.3,
            "coords": {"x": 1.0, "y": 2.0, "z": 3.0},
        }]

    monkeypatch.setattr(systems, "fetch_nearest_neutron_star", fake_fetch)

    response = client.get(
        "/nearest-neutron-star",
        params={"system_name": "HIP 87621"},
    )

    assert response.status_code == 200
    payload = response.json()
    assert isinstance(payload, list)
    assert payload[0]["neutron_name"] == "PSR"
    assert payload[0]["coords"] == {"x": 1.0, "y": 2.0, "z": 3.0}


def test_nearest_neutron_star_endpoint_not_found(monkeypatch):
    async def fake_fetch(system_name):
        return None

    monkeypatch.setattr(systems, "fetch_nearest_neutron_star", fake_fetch)

    response = client.get(
        "/nearest-neutron-star",
        params={"system_name": "Unknown"},
    )

    assert response.status_code == 404
    assert response.json()["error"] == "No neutron star found"


def test_nearest_neutron_star_coords_endpoint_success(monkeypatch):
    async def fake_fetch(x, y, z):
        assert (x, y, z) == (1.0, 2.0, 3.0)
        return [{
            "neutron_id64": 333,
            "neutron_name": "Coords Pulsar",
            "distance_ly": 88.0,
            "coords": {"x": 9.0, "y": 8.0, "z": 7.0},
        }]

    monkeypatch.setattr(
        systems, "fetch_nearest_neutron_star_at_coords", fake_fetch
    )

    response = client.get(
        "/nearest-neutron-star/coords",
        params={"x": 1.0, "y": 2.0, "z": 3.0},
    )

    assert response.status_code == 200
    payload = response.json()
    assert isinstance(payload, list)
    assert payload[0]["distance_ly"] == 88.0
    assert payload[0]["coords"] == {"x": 9.0, "y": 8.0, "z": 7.0}


def test_nearest_neutron_star_coords_endpoint_not_found(monkeypatch):
    async def fake_fetch(x, y, z):
        return None

    monkeypatch.setattr(
        systems, "fetch_nearest_neutron_star_at_coords", fake_fetch
    )

    response = client.get(
        "/nearest-neutron-star/coords",
        params={"x": 1.0, "y": 2.0, "z": 3.0},
    )

    assert response.status_code == 404
    assert response.json()["error"] == "No neutron star found"


def test_total_systems_endpoint_success(monkeypatch):
    async def fake_fetch():
        return 250000000

    monkeypatch.setattr(systems, "fetch_total_systems_from_db", fake_fetch)

    response = client.get("/stats/total-systems")

    assert response.status_code == 200
    assert response.json() == {"total_systems": 250000000}


def test_autocomplete_endpoint_short_query():
    response = client.get("/systems/autocomplete", params={"q": "s"})
    assert response.status_code == 200
    assert response.json() == {"suggestions": []}


def test_autocomplete_endpoint_success(monkeypatch):
    async def fake_fetch(term):
        assert term == "Sol"
        return ["Sol", "Solitude"]

    monkeypatch.setattr(systems, "fetch_system_name_suggestions", fake_fetch)

    response = client.get("/systems/autocomplete", params={"q": " Sol"})

    assert response.status_code == 200
    assert response.json()["suggestions"] == ["Sol", "Solitude"]


def test_fetch_system_names_from_db(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[("Sol",), ("Solace",)],
    )

    suggestions = systems._fetch_system_names_from_db(" sol ", 5)

    assert suggestions == ["Sol", "Solace"]
    assert cursor.executed == [
        (
            f"SET LOCAL statement_timeout = {systems.AUTOCOMPLETE_STATEMENT_TIMEOUT_MS}",
            None,
        ),
        (
            systems.AUTOCOMPLETE_QUERY,
            ("sol%", 5),
        ),
    ]


def test_fetch_system_names_from_db_retry_succeeds(monkeypatch):
    class _RetryCursor:
        def __init__(self):
            self.executed: list[tuple[str, Optional[tuple[str, int]]]] = []
            self.closed = False
            self.select_attempts = 0

        def execute(self, query, params=None):
            self.executed.append((query, params))
            if query.strip().lower().startswith("select"):
                self.select_attempts += 1
                if self.select_attempts == 1:
                    raise systems.psycopg.errors.QueryCanceled("timeout")

        def fetchall(self):
            return [("Stu",), ("Stux",)]

        def close(self):
            self.closed = True

    class _RetryConn:
        def __init__(self, cursor):
            self.cursor_instance = cursor
            self.closed = False
            self.rollback_calls = 0

        def cursor(self):
            return self.cursor_instance

        def rollback(self):
            self.rollback_calls += 1

        def close(self):
            self.closed = True

    cursor = _RetryCursor()
    conn = _RetryConn(cursor)
    monkeypatch.setattr(systems.psycopg, "connect", lambda **_: conn)
    monkeypatch.setattr(systems, "AUTOCOMPLETE_STATEMENT_TIMEOUT_MS", 50)
    monkeypatch.setattr(systems, "AUTOCOMPLETE_TIMEOUT_RETRY_MS", 200)

    suggestions = systems._fetch_system_names_from_db("Stu", 2)

    assert suggestions == ["Stu", "Stux"]
    assert cursor.select_attempts == 2
    assert cursor.closed
    assert conn.closed is False
    assert conn.rollback_calls == 2


def test_fetch_system_names_from_db_handles_timeout(monkeypatch):
    class _TimeoutCursor:
        def __init__(self):
            self.executed: list[tuple[str, Optional[tuple[str, int]]]] = []
            self.closed = False
            self.select_attempts = 0

        def execute(self, query, params=None):
            self.executed.append((query, params))
            if query.strip().lower().startswith("select"):
                self.select_attempts += 1
                raise systems.psycopg.errors.QueryCanceled("timeout")

        def fetchall(self):
            raise AssertionError("fetchall should not be called after timeout")

        def close(self):
            self.closed = True

    class _TimeoutConn:
        def __init__(self, cursor):
            self.cursor_instance = cursor
            self.closed = False
            self.rollback_calls = 0

        def cursor(self):
            return self.cursor_instance

        def rollback(self):
            self.rollback_calls += 1

        def close(self):
            self.closed = True

    cursor = _TimeoutCursor()
    conn = _TimeoutConn(cursor)
    monkeypatch.setattr(systems.psycopg, "connect", lambda **_: conn)
    monkeypatch.setattr(systems, "AUTOCOMPLETE_STATEMENT_TIMEOUT_MS", 20)
    monkeypatch.setattr(systems, "AUTOCOMPLETE_TIMEOUT_RETRY_MS", 40)

    suggestions = systems._fetch_system_names_from_db("Stuemae", 15)

    assert suggestions == []
    assert cursor.closed
    assert conn.closed is False
    assert cursor.select_attempts == 2
    assert conn.rollback_calls == 3


@pytest.mark.anyio
async def test_fetch_system_name_suggestions_uses_local_db_first(monkeypatch):
    def fake_local(term):
        return ["Sol", "Solace"]

    async def fake_spansh(term):
        raise AssertionError(
            "Spansh should not run when the local DB answers"
        )

    async def fake_edsm(term):
        raise AssertionError(
            "EDSM should not run when the local DB answers"
        )

    monkeypatch.setattr(systems, "_local_system_name_suggestions", fake_local)
    monkeypatch.setattr(systems, "_fetch_spansh_autocomplete", fake_spansh)
    monkeypatch.setattr(systems, "_fetch_edsm_autocomplete", fake_edsm)

    result = await systems.fetch_system_name_suggestions.__wrapped__("Sol")  # type: ignore[attr-defined]

    assert result == ["Sol", "Solace"]


@pytest.mark.anyio
async def test_fetch_system_name_suggestions_falls_back_to_spansh(monkeypatch):
    def fake_local(term):
        return []

    async def fake_spansh(term):
        return ["Spansh One", "Spansh Two"]

    async def fake_edsm(term):
        raise AssertionError(
            "EDSM should not run when Spansh succeeds"
        )

    monkeypatch.setattr(systems, "_local_system_name_suggestions", fake_local)
    monkeypatch.setattr(systems, "_fetch_spansh_autocomplete", fake_spansh)
    monkeypatch.setattr(systems, "_fetch_edsm_autocomplete", fake_edsm)

    result = await systems.fetch_system_name_suggestions.__wrapped__("Span")  # type: ignore[attr-defined]

    assert result == ["Spansh One", "Spansh Two"]


@pytest.mark.anyio
async def test_fetch_system_name_suggestions_falls_back_to_edsm(monkeypatch):
    def fake_local(term):
        return []

    async def fake_spansh(term):
        return []

    async def fake_edsm(term):
        return ["HIP 1", "HIP 2"]

    monkeypatch.setattr(systems, "_local_system_name_suggestions", fake_local)
    monkeypatch.setattr(systems, "_fetch_spansh_autocomplete", fake_spansh)
    monkeypatch.setattr(systems, "_fetch_edsm_autocomplete", fake_edsm)

    result = await systems.fetch_system_name_suggestions.__wrapped__("Hip")  # type: ignore[attr-defined]

    assert result == ["HIP 1", "HIP 2"]


@pytest.mark.anyio
async def test_fetch_system_name_suggestions_falls_back_to_db(monkeypatch):
    async def fake_edsm(term):
        return []

    async def fake_spansh(term):
        return []

    def fake_manual(term, limit):
        return ["Edts"]

    fetched = []

    def fake_db(term, limit):
        fetched.append((term, limit))
        return ["sol", "Solace", "Solitude"]

    monkeypatch.setattr(systems, "_fetch_edsm_autocomplete", fake_edsm)
    monkeypatch.setattr(systems, "_fetch_spansh_autocomplete", fake_spansh)
    monkeypatch.setattr(systems, "_manual_name_suggestions", fake_manual)
    monkeypatch.setattr(systems, "_fetch_system_names_from_db", fake_db)

    result = systems._local_system_name_suggestions("Sol")

    assert result == ["sol", "Solace", "Solitude"]
    assert fetched == [("Sol", systems.AUTOCOMPLETE_LIMIT)]


@pytest.mark.anyio
async def test_fetch_system_name_suggestions_falls_back_to_manual(monkeypatch):
    async def fake_edsm(term):
        return []

    async def fake_spansh(term):
        return []

    def fake_manual(term, limit):
        assert limit == systems.AUTOCOMPLETE_LIMIT
        return ["Sol", "sol"]

    def fake_db(term, limit):
        return []

    monkeypatch.setattr(systems, "_fetch_edsm_autocomplete", fake_edsm)
    monkeypatch.setattr(systems, "_fetch_spansh_autocomplete", fake_spansh)
    monkeypatch.setattr(systems, "_manual_name_suggestions", fake_manual)
    monkeypatch.setattr(systems, "_fetch_system_names_from_db", fake_db)

    result = await systems.fetch_system_name_suggestions.__wrapped__("Sol")  # type: ignore[attr-defined]

    assert result == ["Sol"]


@pytest.mark.anyio
async def test_fetch_system_name_suggestions_dedupes_case_and_whitespace(
    monkeypatch,
):
    async def fake_edsm(term):
        return []

    async def fake_spansh(term):
        return []

    def fake_manual(term, limit):
        return []

    def fake_db(term, limit):
        return [" Hip 87621", "HIP 87621", "HIP 87622"]

    monkeypatch.setattr(systems, "_fetch_edsm_autocomplete", fake_edsm)
    monkeypatch.setattr(systems, "_fetch_spansh_autocomplete", fake_spansh)
    monkeypatch.setattr(systems, "_manual_name_suggestions", fake_manual)
    monkeypatch.setattr(systems, "_fetch_system_names_from_db", fake_db)

    result = await systems.fetch_system_name_suggestions.__wrapped__("HIP 876")  # type: ignore[attr-defined]

    assert result == ["Hip 87621", "HIP 87622"]


@pytest.mark.anyio
async def test__fetch_edsm_autocomplete_handles_payload(monkeypatch):
    class _Resp:
        status_code = 200

        def raise_for_status(self):
            return None

        def json(self):
            return ["Alpha", {"value": "Beta"}, {"name": "Gamma"}]

    class _Client:
        def __init__(self, *_, **__):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url, params=None):
            return _Resp()

    monkeypatch.setattr(systems.httpx, "AsyncClient", _Client)

    result = await systems._fetch_edsm_autocomplete("Al")
    assert result == ["Alpha", "Beta", "Gamma"]


@pytest.mark.anyio
async def test__fetch_spansh_autocomplete_parses_dict(monkeypatch):
    class _Resp:
        status_code = 200

        def raise_for_status(self):
            return None

        def json(self):
            return {"results": ["One", {"name": "Two"}, {"value": "Three"}]}

    class _Client:
        def __init__(self, *_, **__):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url, params=None):
            return _Resp()

    monkeypatch.setattr(systems.httpx, "AsyncClient", _Client)

    result = await systems._fetch_spansh_autocomplete("Sp")
    assert result == ["One", "Two", "Three"]


def test__extract_spansh_results_various_formats():
    payload = {"results": ["One", {"name": "Two"}, {"value": "Three"}, 123, None]}
    assert systems._extract_spansh_results(payload) == ["One", "Two", "Three"]

    payload = ["Alpha", {"value": "Beta"}]
    assert systems._extract_spansh_results(payload) == ["Alpha", "Beta"]

    assert systems._extract_spansh_results("invalid") == []


def test_apply_mode_scaling_edsm_handles_units():
    source = [
        {
            "radius": 695500000,
            "type": "Star",
            "star_type": "G (Yellow) Star",
            "gravity": Decimal("19.614"),
            "surface_gravity": 19.614,
            "semiMajorAxis": 149597870700,
            "semi_major_axis": 299195741400,
            "surfacePressure": 101325,
            "surface_pressure": 202650,
        },
        {
            "radius": 2000,
            "type": "Planet",
            "planet_class": "Earthlike body",
            "gravity": 9.807,
            "surface_gravity": 19.614,
        },
    ]

    scaled = systems._apply_mode_scaling(
        [body.copy() for body in source], "edsm"
    )
    star, planet = scaled
    assert star["radius"] == pytest.approx(1.0)
    assert star["gravity"] == pytest.approx(2.0)
    assert star["surface_gravity"] == pytest.approx(2.0)
    assert star["semiMajorAxis"] == pytest.approx(1.0)
    assert star["semi_major_axis"] == pytest.approx(2.0)
    assert star["surfacePressure"] == pytest.approx(1.0)
    assert star["surface_pressure"] == pytest.approx(2.0)

    assert planet["radius"] == pytest.approx(2.0)
    assert planet["gravity"] == pytest.approx(1.0)
    assert planet["surface_gravity"] == pytest.approx(2.0)


def test_bodies_mode_query_passthrough(monkeypatch):
    def fake_fetch_bodies_from_db(name_or_id, mode=None, body_id=None):
        return [{"name_or_id": name_or_id, "mode": mode}]

    monkeypatch.setattr(
        systems, "fetch_bodies_from_db", fake_fetch_bodies_from_db
    )

    response = client.get(
        "/bodies", params={"name_or_id": "Sol", "mode": "edsm"}
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload[0]["mode"] == "edsm"


def test_bodies_with_explicit_body_id(monkeypatch):
    captured = {}

    def fake_fetch_bodies_from_db(name_or_id, mode=None, body_id=None):
        captured["args"] = (name_or_id, mode, body_id)
        return [{"name_or_id": name_or_id, "body_id": body_id}]

    monkeypatch.setattr(
        systems, "fetch_bodies_from_db", fake_fetch_bodies_from_db
    )

    response = client.get(
        "/bodies", params={"name_or_id": "Sol", "body_id": 42}
    )

    assert response.status_code == 200
    assert response.json()[0]["body_id"] == 42
    assert captured["args"] == ("Sol", None, 42)


def test_load_cors_origins_respects_env(monkeypatch):
    monkeypatch.setenv("CORS_ORIGINS", " https://a.example ,http://b.local ")
    assert systems._load_cors_origins() == [
        "https://a.example",
        "http://b.local",
    ]


def test_wildcard_cors_disables_credentials(monkeypatch):
    monkeypatch.setenv("CORS_ORIGINS", "*")
    origins = systems._load_cors_origins()
    assert origins == ["*"]
    assert systems._allow_cors_credentials(origins) is False


def test_read_index_uses_configured_path(tmp_path, monkeypatch):
    custom_index = tmp_path / "custom.html"
    custom_index.write_text("<html>staging</html>", encoding="utf-8")

    monkeypatch.setattr(systems, "INDEX_HTML_PATH", str(custom_index))

    response = systems.read_index()
    assert isinstance(response, FileResponse)
    assert response.path == str(custom_index)


def test_app_files_revalidate_but_images_do_not():
    for path in ("/", "/static/route-panel.js", "/static/milkyway.css"):
        assert client.get(path).headers.get("cache-control") == "no-cache", path
    assert "cache-control" not in client.get("/static/favicon.png").headers


def test_get_request_logs_user_agent(caplog):
    caplog.set_level("INFO", logger="uvicorn.error")

    response = client.get(
        "/systems/autocomplete",
        params={"q": "s"},
        headers={
            "User-Agent": "pytest-agent/1.0",
            "Referer": "https://example.test/from",
        },
    )

    assert response.status_code == 200
    message = next(
        rec.getMessage()
        for rec in caplog.records
        if rec.name == "uvicorn.error"
        and 'request_details method=GET path="/systems/autocomplete"' in rec.getMessage()
    )
    assert 'query="q=s"' in message
    assert 'ua="pytest-agent/1.0"' in message
    assert 'referer="https://example.test/from"' in message
    assert "duration_ms=" in message


@pytest.mark.anyio
async def test_favicon_serves_static_png():
    response = await systems.favicon()
    assert isinstance(response, FileResponse)
    assert response.path.endswith(os.path.join("static", "favicon.png"))


def test_get_neighbors_returns_500_on_error(monkeypatch):
    async def boom(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(systems, "fetch_neighbors_from_db", boom)
    monkeypatch.setattr(
        systems, "_neighbors_density_probe_sync", lambda *a: 0
    )

    response = client.get(
        "/neighbors",
        params={"x": 1, "y": 2, "z": 3, "radius": 10},
    )

    assert response.status_code == 500
    # Generic error only: the exception text ("boom") must never leak.
    assert response.json() == {"error": "Neighbors query failed"}


@pytest.mark.anyio("asyncio")
async def test_fetch_coords_for_systems_empty_list_short_circuits(monkeypatch):
    called = False

    def boom(*args, **kwargs):
        nonlocal called
        called = True
        raise AssertionError("DB should not be hit")

    monkeypatch.setattr(systems.psycopg, "connect", boom)

    result = await systems.fetch_coords_for_systems.__wrapped__([])  # type: ignore[attr-defined]
    assert result == {}
    assert called is False


@pytest.mark.anyio("asyncio")
async def test_fetch_coords_for_systems_returns_map(monkeypatch):
    _patch_db(
        monkeypatch,
        rows=[(42, "POINT Z (1 2 3)")],
    )

    result = await systems.fetch_coords_for_systems.__wrapped__([42])  # type: ignore[attr-defined]
    assert result[42] == {"x": 1.0, "y": 2.0, "z": 3.0}


@pytest.mark.anyio("asyncio")
async def test_fetch_neighbors_from_db_parses_rows(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[(99, "Sol", "G", "POINT Z (1 2 3)", 4.2)],
    )

    rows = await systems.fetch_neighbors_from_db.__wrapped__(
        0, 0, 0, 10, 25
    )  # type: ignore[attr-defined]
    assert rows == [
        {
            "id64": "99",
            "name": "Sol",
            "mainstar": "G",
            "coords": {"x": 1.0, "y": 2.0, "z": 3.0},
            "distance": 4.2,
        }
    ]

    executed = cursor.executed
    if systems.NEIGHBORS_STATEMENT_TIMEOUT_MS > 0:
        assert executed[0][0].startswith("SET LOCAL statement_timeout")
        select_call = executed[1]
    else:
        select_call = executed[0]
    assert select_call[0].strip().startswith("WITH ref AS")
    assert select_call[1][-1] == 25


@pytest.mark.anyio("asyncio")
async def test_fetch_neighbors_includes_observed_allegiance(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[
            (
                99,
                "Sol",
                "G",
                "POINT Z (1 2 3)",
                4.2,
                ["Argon"],
                ["Iron"],
                "Federation",
            )
        ],
    )

    rows = await systems.fetch_neighbors_from_db.__wrapped__(
        0, 0, 0, 10, 25, include_facets=True, include_allegiance=True
    )  # type: ignore[attr-defined]

    assert rows[0]["allegiance"] == "Federation"
    assert rows[0]["atmosphere_gases"] == ["Argon"]
    select_query, _ = cursor.executed[-1]
    assert "LEFT JOIN system_allegiances sa" in select_query


@pytest.mark.anyio("asyncio")
async def test_fetch_neighbors_page_from_db_returns_cursor(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[
            (99, "Sol", "G", "POINT Z (1 2 3)", 4.2),
            (100, "Achenar", "A", "POINT Z (4 5 6)", 5.2),
            (101, "Alioth", "F", "POINT Z (7 8 9)", 6.2),
        ],
    )

    payload = await systems.fetch_neighbors_page_from_db.__wrapped__(
        0, 0, 0, 10, 2, None, None, None
    )  # type: ignore[attr-defined]

    assert len(payload["items"]) == 2
    assert payload["has_more"] is True
    assert payload["next_cursor"]
    decoded = systems._decode_neighbors_cursor(payload["next_cursor"])
    assert decoded == (5.2, "Achenar", 100)
    select_query, select_params = cursor.executed[-1]
    assert "WHERE (\n                    distance > %s" not in select_query
    assert select_params == (0, 0, 0, 10, 3)


@pytest.mark.anyio("asyncio")
async def test_fetch_neighbors_page_from_db_with_cursor_uses_keyset(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[
            (101, "Alioth", "F", "POINT Z (7 8 9)", 6.2),
        ],
    )

    payload = await systems.fetch_neighbors_page_from_db.__wrapped__(
        0, 0, 0, 10, 2, 5.2, "Achenar", 100
    )  # type: ignore[attr-defined]

    assert payload["items"][0]["id64"] == "101"
    select_query, select_params = cursor.executed[-1]
    assert "WHERE (\n                    distance > %s" in select_query
    assert select_params == (0, 0, 0, 10, 5.2, 5.2, "Achenar", 5.2, "Achenar", 100, 3)


@pytest.mark.anyio("asyncio")
async def test_fetch_neighbors_from_db_applies_optional_filters(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        rows=[(99, "Sol", "G", "POINT Z (1 2 3)", 4.2)],
    )

    rows = await systems.fetch_neighbors_from_db.__wrapped__(  # type: ignore[attr-defined]
        0, 0, 0, 10, 25, "Argon", "Selenium"
    )
    assert rows[0]["id64"] == "99"
    select_query, select_params = cursor.executed[-1]
    assert "body_atmospheres" in select_query
    assert "body_materials" in select_query
    assert "%Argon%" in select_params
    assert "%Selenium%" in select_params


@pytest.mark.anyio("asyncio")
async def test_fetch_system_from_db_numeric(monkeypatch):
    _patch_db(
        monkeypatch,
        first=(123, "Sol", "G", "POINT Z (1 2 3)"),
    )

    result = await systems.fetch_system_from_db.__wrapped__("123")  # type: ignore[attr-defined]
    assert result == {
        "id64": 123,
        "name": "Sol",
        "mainstar": "G",
        "coords": {"x": 1.0, "y": 2.0, "z": 3.0},
    }


@pytest.mark.anyio("asyncio")
async def test_fetch_system_from_db_by_name(monkeypatch):
    cursor = _patch_db(
        monkeypatch,
        first=(321, "Alioth", "A", "POINT Z (-1 0 1)"),
    )

    result = await systems.fetch_system_from_db.__wrapped__("Alioth")  # type: ignore[attr-defined]
    assert result["name"] == "Alioth"
    assert "LOWER(s.name)" in cursor.executed[0][0]
    assert "ORDER BY EXISTS" in cursor.executed[0][0]


@pytest.mark.anyio("asyncio")
async def test_fetch_system_from_db_none(monkeypatch):
    _patch_db(monkeypatch, first=None)
    result = await systems.fetch_system_from_db.__wrapped__("Unknown")  # type: ignore[attr-defined]
    assert result is None


def test_fetch_bodies_from_db_returns_rows(monkeypatch):
    description = [
        ("system_id64", None),
        ("body_id", None),
        ("body_name", None),
        ("type", None),
    ]
    _patch_db(
        monkeypatch,
        rows=[(123, 7, "Sol A", "Star")],
        description=description,
    )

    bodies = systems.fetch_bodies_from_db("123", mode=None, body_id=7)
    assert bodies == [
        {
            "system_id64": 123,
            "body_id": 7,
            "body_name": "Sol A",
            "type": "Star",
        }
    ]


def test_fetch_bodies_from_db_returns_none_when_empty(monkeypatch):
    cursor = _patch_db(monkeypatch, rows=[], description=[])
    cursor.description = []

    assert systems.fetch_bodies_from_db("Sol") is None


def test_fetch_bodies_from_db_named_filter(monkeypatch):
    description = [
        ("system_id64", None),
        ("body_id", None),
    ]
    cursor = _patch_db(
        monkeypatch,
        rows=[(999, 1)],
        first=(999,),
        description=description,
    )

    systems.fetch_bodies_from_db("Sol", body_id=1)
    id_lookup_query = cursor.executed[0][0]
    assert "SELECT s.id64" in id_lookup_query
    assert "LOWER(s.name)" in id_lookup_query
    assert "ORDER BY EXISTS" in id_lookup_query

    bodies_query = cursor.executed[1][0]
    assert "b.system_id64 = %s" in bodies_query
    assert "AND b.body_id = %s" in bodies_query


@pytest.mark.anyio("asyncio")
async def test_proxy_edsm_bodies_success(monkeypatch):
    class DummyResponse:
        status_code = 200

        def json(self):
            return {"status": "ok"}

    class DummyClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, params):
            # The inner fetcher receives the CANONICAL stored name.
            assert params == {"systemName": "Sol"}
            return DummyResponse()

    monkeypatch.setattr(systems.httpx, "AsyncClient", DummyClient)

    payload = await systems._fetch_edsm_bodies_cached.__wrapped__("Sol")  # type: ignore[attr-defined]
    assert payload == {"status": "ok"}


def test_proxy_edsm_bodies_unknown_system_404(monkeypatch):
    # Unknown systems never reach EDSM: the proxy is not an open relay, and the
    # 1-day Redis cache stays keyed by real systems only.
    monkeypatch.setattr(systems, "_canonical_system_name_sync", lambda n: None)

    def must_not_proxy(*a, **k):
        raise AssertionError("EDSM reached for an unknown system")

    monkeypatch.setattr(systems.httpx, "AsyncClient", must_not_proxy)
    response = client.get("/edsm/bodies", params={"systemName": "NopeNope"})
    assert response.status_code == 404


@pytest.mark.anyio("asyncio")
async def test_proxy_edsm_bodies_non_200(monkeypatch):
    class DummyResponse:
        status_code = 500

        def json(self):
            return {}

    class DummyClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

    async def _aexit(self, exc_type, exc, tb):
        return False

    async def _get(self, url, params):
        return DummyResponse()

    DummyClient.__aexit__ = _aexit  # type: ignore[attr-defined]
    DummyClient.get = _get  # type: ignore[attr-defined]

    monkeypatch.setattr(
        systems.httpx, "AsyncClient", lambda *args, **kwargs: DummyClient()
    )

    with pytest.raises(HTTPException) as excinfo:
        await systems._fetch_edsm_bodies_cached.__wrapped__("Sol")  # type: ignore[attr-defined]
    assert excinfo.value.status_code == 502


@pytest.mark.anyio("asyncio")
async def test_proxy_edsm_bodies_timeout(monkeypatch):
    class DummyClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

    async def _aexit(self, exc_type, exc, tb):
        return False

    async def _get(self, url, params):
        raise systems.httpx.ReadTimeout("boom")

    DummyClient.__aexit__ = _aexit  # type: ignore[attr-defined]
    DummyClient.get = _get  # type: ignore[attr-defined]

    monkeypatch.setattr(
        systems.httpx, "AsyncClient", lambda *args, **kwargs: DummyClient()
    )

    with pytest.raises(HTTPException) as excinfo:
        await systems._fetch_edsm_bodies_cached.__wrapped__("Sol")  # type: ignore[attr-defined]
    assert excinfo.value.status_code == 504


def test_bodies_endpoint_returns_404(monkeypatch):
    monkeypatch.setattr(systems, "fetch_bodies_from_db", lambda *_, **__: None)
    response = client.get("/bodies", params={"name_or_id": "Sol"})
    assert response.status_code == 404
    assert response.json()["error"] == systems.SYSTEM_NOT_FOUND


def test_coords_predict_not_found(monkeypatch):
    monkeypatch.setattr(systems.system, "from_name", lambda *_, **__: None)
    monkeypatch.setattr(systems.system, "from_id64", lambda *_, **__: None)

    response = client.get("/coords/predict", params={"q": "Unknown"})
    assert response.status_code == 404


def test_coords_predict_exception(monkeypatch):
    def boom(*args, **kwargs):
        raise RuntimeError("fail")

    monkeypatch.setattr(systems.system, "from_name", boom)
    monkeypatch.setattr(systems.system, "from_id64", boom)

    response = client.get("/coords/predict", params={"q": "Alioth"})
    assert response.status_code == 500
    # Generic error only: the exception text ("fail") must never leak.
    assert response.json() == {"error": "Prediction failed"}


def test_proxy_spansh_system_removed():
    # Dead endpoint deleted (declutter + it was an uncached open relay).
    response = client.get("/spansh/system/1")
    assert response.status_code == 404


@pytest.mark.anyio("asyncio")
async def test_proxy_spansh_faction_presence(monkeypatch):
    class DummyResponse:
        def __init__(self, status, payload):
            self.status_code = status
            self._payload = payload

        def json(self):
            return self._payload

    class DummyClient:
        def __init__(self, *args, **kwargs):
            self.get_calls = 0

        async def __aenter__(self):
            return self

    async def _aexit(self, exc_type, exc, tb):
        return False

    async def _post(self, url, json):
        return DummyResponse(200, {"search_reference": "abc"})

    async def _get(self, url, params):
        self.get_calls += 1
        return DummyResponse(
            200,
            {
                "results": [
                    {
                        "id64": 500,
                        "name": "Foo",
                        "controlling_minor_faction": "Test Faction",
                    }
                ],
                "count": 1,
            },
        )

    DummyClient.__aexit__ = _aexit  # type: ignore[attr-defined]
    DummyClient.post = _post  # type: ignore[attr-defined]
    DummyClient.get = _get  # type: ignore[attr-defined]

    dummy_client = DummyClient()
    monkeypatch.setattr(
        systems.httpx, "AsyncClient", lambda *args, **kwargs: dummy_client
    )

    async def fake_fetch_coords(id64_list):
        return {500: {"x": 0, "y": 0, "z": 0}}

    monkeypatch.setattr(systems, "fetch_coords_for_systems", fake_fetch_coords)

    payload = await systems.proxy_spansh_faction_presence.__wrapped__(faction="Test Faction")  # type: ignore[attr-defined]
    assert payload["results"][0]["coords"] == {"x": 0, "y": 0, "z": 0}


@pytest.mark.anyio("asyncio")
async def test_proxy_spansh_autocomplete_controlling_minor_faction(
    monkeypatch,
):
    class DummyResponse:
        def __init__(self, payload):
            self._payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    class DummyClient:
        async def __aenter__(self):
            return self

    async def _aexit(self, exc_type, exc, tb):
        return False

    async def _get(self, url, params):
        assert params["q"] == "med"
        return DummyResponse({"values": ["Med"]})

    DummyClient.__aexit__ = _aexit  # type: ignore[attr-defined]
    DummyClient.get = _get  # type: ignore[attr-defined]

    monkeypatch.setattr(
        systems.httpx,
        "AsyncClient",
        lambda *args, **kwargs: DummyClient(),
    )

    payload = await systems._fetch_faction_autocomplete_cached.__wrapped__(  # type: ignore[attr-defined]
        "med"
    )
    assert payload == {"values": ["Med"]}


@pytest.mark.anyio("asyncio")
async def test_proxy_spansh_autocomplete_normalizes_and_bounds(monkeypatch):
    seen = {}

    async def fake_cached(query):
        seen["q"] = query
        return {"values": []}

    monkeypatch.setattr(
        systems, "_fetch_faction_autocomplete_cached", fake_cached
    )
    # Endpoint lowercases + strips before the cache, so case variants share one
    # Redis entry.
    await systems.proxy_spansh_autocomplete_controlling_minor_faction(q=" MeD ")
    assert seen["q"] == "med"

    # Whitespace-padded short fragment: strips below the minimum -> 400.
    with pytest.raises(HTTPException) as excinfo:
        await systems.proxy_spansh_autocomplete_controlling_minor_faction(q="a ")
    assert excinfo.value.status_code == 400


def test_proxy_spansh_autocomplete_bounds_enforced():
    # FastAPI validation: too-short and too-long fragments never reach spansh.
    assert client.get(
        "/spansh/autocomplete_controlling_minor_faction", params={"q": "a"}
    ).status_code == 422
    assert client.get(
        "/spansh/autocomplete_controlling_minor_faction",
        params={"q": "x" * 65},
    ).status_code == 422


def test_admin_page_route():
    response = client.get("/admin")
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]


def test_list_admin_actions_disabled_without_token(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)

    response = client.get("/admin/actions")
    assert response.status_code == 503
    assert response.json()["detail"] == "Admin actions disabled"


def test_list_admin_actions_rejects_invalid_token(monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "secret-token")

    response = client.get(
        "/admin/actions", headers={"x-admin-token": "wrong-token"}
    )
    assert response.status_code == 403
    assert response.json()["detail"] == "Invalid admin token"


def test_list_admin_actions_success(monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "secret-token")

    response = client.get(
        "/admin/actions", headers={"x-admin-token": "secret-token"}
    )
    assert response.status_code == 200
    payload = response.json()
    actions = {action["id"]: action for action in payload["actions"]}
    assert "bodies-spansh-refresh" in actions
    assert "system-spansh-refresh" in actions
    for action in actions.values():
        assert action["parameters"][0]["name"] == "system_id64"


def test_run_admin_action_dispatches_spansh_refresh(monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "secret-token")

    async def fake_refresh_bodies_from_spansh(system_id64):
        return {"status": "ok", "system_id64": system_id64}

    monkeypatch.setattr(
        systems,
        "refresh_bodies_from_spansh",
        fake_refresh_bodies_from_spansh,
    )

    response = client.post(
        "/admin/actions/bodies-spansh-refresh",
        headers={"x-admin-token": "secret-token"},
        json={"params": {"system_id64": "42"}},
    )
    assert response.status_code == 200
    assert response.json() == {
        "action": "bodies-spansh-refresh",
        "result": {"status": "ok", "system_id64": 42},
    }


def test_run_admin_action_dispatches_system_refresh(monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "secret-token")

    async def fake_refresh_system_from_spansh(system_id64):
        return {"status": "ok", "system_id64": system_id64}

    monkeypatch.setattr(
        systems,
        "refresh_system_from_spansh",
        fake_refresh_system_from_spansh,
    )

    response = client.post(
        "/admin/actions/system-spansh-refresh",
        headers={"x-admin-token": "secret-token"},
        json={"params": {"system_id64": "42"}},
    )
    assert response.status_code == 200
    assert response.json() == {
        "action": "system-spansh-refresh",
        "result": {"status": "ok", "system_id64": 42},
    }


def _reset_key_store(monkeypatch, tmp_path):
    """Point the managed-key store at a temp file and clear its read cache."""
    key_file = str(tmp_path / "keys.json")
    monkeypatch.setattr(systems.entitlements, "_KEYS_FILE", key_file)
    systems.entitlements._KEYS_CACHE["mtime"] = None
    systems.entitlements._KEYS_CACHE["records"] = []
    return key_file


def test_admin_keys_requires_token(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    assert client.get("/admin/keys").status_code == 503


def test_admin_keys_create_list_revoke(monkeypatch, tmp_path):
    monkeypatch.setenv("ADMIN_TOKEN", "secret-token")
    _reset_key_store(monkeypatch, tmp_path)
    headers = {"x-admin-token": "secret-token"}

    # Starts empty.
    response = client.get("/admin/keys", headers=headers)
    assert response.status_code == 200
    assert response.json()["keys"] == []

    # Create with a generated value: returned in full exactly once.
    response = client.post("/admin/keys", headers=headers, json={"label": "alice"})
    assert response.status_code == 200
    record = response.json()["key"]
    full_key = record["key"]
    assert full_key and record["label"] == "alice" and record["id"]

    # The generated key immediately unlocks gated features.
    assert full_key in systems.entitlements._configured_keys()

    # Listing masks the value and never leaks the full key.
    keys = client.get("/admin/keys", headers=headers).json()["keys"]
    assert len(keys) == 1
    assert keys[0]["label"] == "alice"
    assert "key" not in keys[0]
    assert full_key not in keys[0]["preview"]

    # Custom value accepted; a duplicate is rejected.
    response = client.post(
        "/admin/keys", headers=headers, json={"label": "bob", "key": "k-custom-123456"}
    )
    assert response.status_code == 200
    response = client.post(
        "/admin/keys", headers=headers, json={"key": "k-custom-123456"}
    )
    assert response.status_code == 409

    # Revoke by id; a second revoke of the same id is a 404.
    alice_id = keys[0]["id"]
    assert client.delete(f"/admin/keys/{alice_id}", headers=headers).status_code == 200
    assert client.delete(f"/admin/keys/{alice_id}", headers=headers).status_code == 404
    remaining = client.get("/admin/keys", headers=headers).json()["keys"]
    assert [k["label"] for k in remaining] == ["bob"]
    assert full_key not in systems.entitlements._configured_keys()


def test_favicon_and_index_routes(tmp_path, monkeypatch):
    # ensure static dir accessible
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    (static_dir / "favicon.png").write_bytes(b"png")
    (static_dir / "index.html").write_text("<!doctype html>")

    monkeypatch.chdir(tmp_path)

    local_app = FastAPI()
    local_app.mount("/static", StaticFiles(directory="static"), name="static")

    @local_app.get("/favicon.ico")
    async def favicon():
        return FileResponse("static/favicon.png")

    @local_app.get("/")
    def read_index():
        return FileResponse(os.path.join("static", "index.html"))

    local_client = TestClient(local_app)
    assert local_client.get("/favicon.ico").status_code == 200
    assert local_client.get("/").status_code == 200


def test_materialize_predicted_name_appends_sequence():
    # A no-N1 boxel proto ends in the mass-code letter and must get the N2=0
    # suffix ("...b" -> "...b0"), not stay truncated (the old bug). An N1 proto
    # ends in "-"; a complete name (ends in a digit) is left untouched.
    m = systems._materialize_predicted_name
    assert m("Pru Theia FK-A b") == "Pru Theia FK-A b0"
    assert m("Pru Theia IW-W b1-") == "Pru Theia IW-W b1-0"
    assert m("Flyua Dryoae ZQ-K d9-54") == "Flyua Dryoae ZQ-K d9-54"
    assert m("") == ""


def test_profiled_raises_once_when_row_budget_exceeded(monkeypatch):
    # Crossing the cumulative row budget raises exactly once (the solver falls
    # back to the beam); subsequent fetches proceed unbudgeted but profiled.
    monkeypatch.setattr(systems, "_ROUTE_DB_ROW_BUDGET", 10)
    prof = {"db_ms": 0.0, "db_calls": 0, "db_rows": 0}
    fetch = systems._profiled(prof, lambda: [1] * 8)
    fetch()  # 8 rows, under budget
    fetch()  # 16 rows, over -- but checked BEFORE the fetch, so still passes
    with pytest.raises(systems._DbBudgetExceeded):
        fetch()
    assert prof["db_budget_hit"] is True
    assert fetch() == [1] * 8  # beam fetches keep working after the trip
    assert prof["db_calls"] == 3  # the raising call never reached the DB


def test_solve_route_core_falls_back_to_beam_on_db_budget(monkeypatch):
    # A graph solve that trips the row budget abandons the graph (and any
    # injection retry pass) and lands on the beam fallback.
    from contextlib import contextmanager

    @contextmanager
    def fake_conn():
        yield object()

    calls = {"graph": 0}

    def exploding_graph(*a, **k):
        calls["graph"] += 1
        raise systems._DbBudgetExceeded("test")

    monkeypatch.setattr(systems, "_db_connection", fake_conn)
    monkeypatch.setattr(systems, "_neutron_index", object())
    monkeypatch.setattr(systems.routing, "graph_route", exploding_graph)
    monkeypatch.setattr(
        systems.routing, "solve_route", lambda *a, **k: {"total_jumps": 3}
    )
    result = systems._solve_route_core(
        {"db_ms": 0.0, "db_calls": 0, "db_rows": 0},
        (0.0, 0.0, 0.0), (100.0, 0.0, 0.0), 50.0, None, inject_mult=2.0,
    )
    assert result["engine"] == "beam"
    assert calls["graph"] == 1  # the injection pass is skipped, not retried
