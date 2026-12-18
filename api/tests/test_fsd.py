import pathlib
import json
import sys

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from api import fsd

# Minimal Caspian-class build (tester's Cobra MkV); known EDSY max range 67.72 ly.
COBRA_SLEF = (
    '[{"header":{"appName":"EDSY"},"data":{"event":"Loadout","Ship":"cobramkv",'
    '"UnladenMass":194.85,"MaxJumpRange":67.716111,'
    '"FuelCapacity":{"Main":32,"Reserve":0.49},"Modules":['
    '{"Slot":"FrameShiftDrive","Item":"int_hyperdrive_overcharge_size4_class5",'
    '"Engineering":{"Modifiers":[{"Label":"FSDOptimalMass","Value":1034.28},'
    '{"Label":"MaxFuelPerJump","Value":3.2}]}},'
    '{"Slot":"Slot01_Size5","Item":"int_guardianfsdbooster_size5"},'
    '{"Slot":"Slot02_Size4","Item":"int_fuelscoop_size4_class5"}]}}]'
)


def test_parse_loadout_game_accurate_params():
    p = fsd.parse_loadout(COBRA_SLEF)
    assert p is not None
    assert p.fuel_power == 2.3
    assert p.fuel_multiplier == 0.013
    assert p.optimal_mass == 1034.28
    # base_mass is UnladenMass only; the reserve is tracked separately and is
    # NOT part of the jump mass (the game excludes it). spansh's base_mass
    # convention (unladen + reserve) is re-applied only in the spansh request.
    assert round(p.base_mass, 2) == 194.85
    assert round(p.reserve_size, 2) == 0.49
    assert p.max_fuel_per_jump == 3.2
    assert p.range_boost == 10.5             # Guardian booster size 5
    assert p.tank_size == 32.0
    assert p.has_scoop is True


def test_max_range_matches_edsy():
    p = fsd.parse_loadout(COBRA_SLEF)
    # Must reproduce the game/EDSY numbers exactly (reserve excluded from mass).
    # Lightest-practical (one-jump fuel) range = the ship's advertised max.
    assert abs(p.max_range_light() - 67.72) < 0.1
    # Full-tank (laden) range = what the plotter plans at; EDSY shows ~60.45.
    assert abs(p.max_range_full() - 60.45) < 0.1


def test_range_grows_as_fuel_burns():
    p = fsd.parse_loadout(COBRA_SLEF)
    assert p.jump_range(32) < p.jump_range(16) < p.jump_range(0.5)


def test_fuel_cost_capped_and_monotonic():
    p = fsd.parse_loadout(COBRA_SLEF)
    # A longer jump costs more fuel; heavier (more fuel aboard) costs more.
    assert p.fuel_cost(60, 16) < p.fuel_cost(67, 16)
    assert p.fuel_cost(60, 5) < p.fuel_cost(60, 30)


def test_no_fsd_returns_none():
    assert fsd.parse_loadout('[{"data":{"event":"Loadout","Modules":[]}}]') is None


def test_lowercase_slot_name_parses():
    # EDDiscovery exports lowercase slot names ("frameshiftdrive"); the game
    # journal capitalises them ("FrameShiftDrive"). Both must parse.
    slef = (
        '[{"header":{"appName":"EDDiscovery"},"data":{"event":"Loadout",'
        '"Ship":"mandalay","UnladenMass":254.6,'
        '"FuelCapacity":{"Main":32,"Reserve":0.5},"Modules":['
        '{"Slot":"frameshiftdrive",'
        '"Item":"int_hyperdrive_overcharge_size5_class5",'
        '"Engineering":{"Modifiers":[{"Label":"FSDOptimalMass","Value":1894.1}]}},'
        '{"Slot":"slot02_size5","Item":"int_guardianfsdbooster_size5"},'
        '{"Slot":"slot01_size6","Item":"int_fuelscoop_size6_class5"}]}}]'
    )
    p = fsd.parse_loadout(slef)
    assert p is not None
    assert p.optimal_mass == 1894.1
    assert p.range_boost == 10.5
    assert p.has_scoop is True


def test_malformed_input_returns_none_not_raises():
    # Non-JSON / wrong-shape input must yield None, never an exception
    # (the /route/ship endpoint turns None into a clean 422).
    assert fsd.parse_loadout("not json at all") is None
    assert fsd.parse_loadout("") is None
    assert fsd.parse_loadout("[]") is None
    assert fsd.parse_loadout("{}") is None
    assert fsd.parse_loadout('{"data": 123}') is None


def _jump(dist, neutron=False, spectral=None):
    return {"distance_jumped": dist, "neutron_star": neutron, "spectral": spectral}


def test_simulate_fuel_flags_over_range_jump():
    p = fsd.parse_loadout(COBRA_SLEF)  # full-tank range ~60.45, light ~67.72
    # A 63 ly regular jump is unreachable on a full tank (heavy ship -> short
    # range), even though the tank has fuel to spare -- flagged over_range, NOT
    # stranded (the two are different failures).
    sim = fsd.simulate_fuel([_jump(63)], p)
    assert sim["over_range_at"] == 0
    assert sim["stranded_at"] is None


def test_simulate_fuel_over_range_feasible_when_light():
    p = fsd.parse_loadout(COBRA_SLEF)
    # The same 63 ly jump IS makeable once the ship is light (longer range).
    sim = fsd.simulate_fuel([_jump(63)], p, start_fuel=10.0)
    assert sim["over_range_at"] is None
    assert sim["stranded_at"] is None


def test_simulate_fuel_boosted_jump_not_over_range():
    p = fsd.parse_loadout(COBRA_SLEF)
    # A 200 ly leap on a full tank is impossible unboosted but fine as a neutron
    # supercharge (4x range), so it must NOT be flagged over_range.
    boosted = {"distance_jumped": 200, "neutron_star": False,
               "spectral": "G", "type": "boost"}
    sim = fsd.simulate_fuel([boosted], p)
    assert sim["over_range_at"] is None


def test_fuel_report_over_range_route_is_unsafe():
    p = fsd.parse_loadout(COBRA_SLEF)
    rep = fsd.fuel_report([_jump(63)], p)
    assert rep["over_range"] is True
    assert rep["safe"] is False


def test_tank_capacity_jumps():
    p = fsd.parse_loadout(COBRA_SLEF)  # tank 32, max fuel/jump 3.2
    assert fsd.tank_capacity_jumps(p) == 10


def test_tank_range_exceeds_naive_jumps_times_full_range():
    # Total distance on one tank, no refuel. Jumps lengthen as the tank empties,
    # so it must exceed tank_jumps * full-tank range (the pilot's napkin number)
    # yet stay below tank_jumps * light-tank range (the unreachable best case).
    p = fsd.parse_loadout(COBRA_SLEF)
    tr = fsd.tank_range(p, 1.0)
    jumps = fsd.tank_capacity_jumps(p)
    assert jumps * p.max_range_full() < tr < jumps * p.max_range_light()
    # Exposed in the ship summary for the UI.
    s = fsd.ship_summary(p)
    assert s["tank_range"] == round(tr, 1)
    # Boosting multiplies the per-jump reach, so the boosted tank range scales.
    assert abs(fsd.tank_range(p, 4.0) - 4.0 * tr) < 1e-6


def test_fuel_report_flags_long_neutron_chain_unsafe():
    p = fsd.parse_loadout(COBRA_SLEF)
    chain = [_jump(60, neutron=True, spectral="N") for _ in range(20)]
    rep = fsd.fuel_report(chain, p)
    assert rep["safe"] is False
    assert rep["stranded"] is True
    assert rep["stranded_at"] is not None
    assert "fuel_after" not in rep  # trimmed from the report


def test_fuel_report_safe_with_periodic_scooping():
    p = fsd.parse_loadout(COBRA_SLEF)
    legs = [_jump(55, neutron=(i % 4 != 3),
                  spectral="N" if i % 4 != 3 else "K (Yellow-Orange) Star")
            for i in range(40)]
    rep = fsd.fuel_report(legs, p)
    assert rep["safe"] is True
    assert rep["stranded"] is False
    assert rep["max_dry_jumps"] < rep["tank_jumps"]


def test_fuel_report_short_dry_run_within_margin_is_safe():
    p = fsd.parse_loadout(COBRA_SLEF)  # capacity 10 jumps
    # 8 neutron hops then a scoopable landing: under the 10-jump tank, safe.
    legs = [_jump(50, neutron=True, spectral="N") for _ in range(8)]
    legs.append(_jump(40, neutron=False, spectral="G (White-Yellow) Star"))
    rep = fsd.fuel_report(legs, p)
    assert rep["safe"] is True
    assert rep["max_dry_jumps"] == 8


def _neutron_chain(n, step=60.0):
    legs, x = [], 0.0
    for i in range(n):
        x += step
        legs.append({"system": f"N{i}", "id64": None, "x": x, "y": 0.0, "z": 0.0,
                     "spectral": "N", "type": "boost", "neutron_star": True,
                     "distance_jumped": step, "distance_left": 0.0})
    return legs, (x, 0.0, 0.0)


def _scoop_fetch(offset=20.0):
    # A scoopable K star 'offset' ly off-axis from any queried position.
    def fetch(pos, radius):
        s = (pos[0], pos[1] + offset, pos[2], "ScoopK", "K (Yellow-Orange) Star")
        return [s] if offset <= radius else []
    return fetch


def test_enforce_fuel_safety_breaks_a_stranding_neutron_chain():
    p = fsd.parse_loadout(COBRA_SLEF)  # ~10-jump tank
    legs, dst = _neutron_chain(20, step=230.0)  # full-throw boosts: ~2.9 t each
    # Baseline: the raw chain strands.
    assert fsd.simulate_fuel(legs, p)["stranded_at"] is not None
    new_legs, info = fsd.enforce_fuel_safety(
        legs, (0.0, 0.0, 0.0), dst, p, _scoop_fetch(), src_name="Start"
    )
    assert info["safe"] is True
    assert info["scoop_stops"] >= 1
    assert len(new_legs) > len(legs)  # detours inserted
    # The enforced route no longer strands, per an independent simulation with
    # the game-accurate burn (the model the enforcer's divert margin uses; the
    # default conservative max-burn sim is a stricter ruler kept for the
    # B2-unsafe guard and can "strand" routes the real tank completes).
    assert fsd.simulate_fuel(new_legs, p, accurate=True)["stranded_at"] is None
    # Detour stars are scoopable K stars inserted as normal jumps.
    assert any(j["system"] == "ScoopK" and j["type"] == "regular" for j in new_legs)


def test_enforce_fuel_safety_leaves_safe_routes_unchanged():
    p = fsd.parse_loadout(COBRA_SLEF)
    legs, dst = _neutron_chain(5)  # well under the 10-jump tank
    new_legs, info = fsd.enforce_fuel_safety(
        legs, (0.0, 0.0, 0.0), dst, p, _scoop_fetch(), src_name="Start"
    )
    assert info["scoop_stops"] == 0
    assert info["safe"] is True
    assert len(new_legs) == len(legs)


def test_enforce_fuel_safety_flags_unsafe_when_no_scoopable_in_range():
    p = fsd.parse_loadout(COBRA_SLEF)
    legs, dst = _neutron_chain(20, step=230.0)
    no_scoop = lambda pos, radius: []  # sparse space: nothing scoopable
    new_legs, info = fsd.enforce_fuel_safety(
        legs, (0.0, 0.0, 0.0), dst, p, no_scoop, src_name="Start"
    )
    assert info["safe"] is False
    assert info["unsafe_at"] is not None
    assert info["scoop_stops"] == 0


def test_enforce_fuel_safety_respects_permit_lock():
    p = fsd.parse_loadout(COBRA_SLEF)
    legs, dst = _neutron_chain(20, step=230.0)
    # Only scoopable candidate is locked -> can't use it -> unsafe.
    locked = lambda name: name == "ScoopK"
    new_legs, info = fsd.enforce_fuel_safety(
        legs, (0.0, 0.0, 0.0), dst, p, _scoop_fetch(), src_name="Start",
        is_locked=locked,
    )
    assert info["safe"] is False


def test_no_fuel_scoop_never_refuels():
    # Without a fuel scoop no star refuels: the scooping route strands, the
    # enforcer can't divert, no leg is marked for refuel, and a route the tank
    # covers alone stays safe (no divert reserve to keep without a scoop).
    p = fsd.parse_loadout(COBRA_SLEF.replace(
        ',{"Slot":"Slot02_Size4","Item":"int_fuelscoop_size4_class5"}', ""))
    assert p.has_scoop is False
    legs = [_jump(55, neutron=(i % 4 != 3), spectral="N" if i % 4 != 3 else "K")
            for i in range(40)]
    assert fsd.fuel_report(legs, p)["stranded"] is True
    fsd.annotate_leg_fuel(legs, p)
    assert not any(leg["must_refuel"] for leg in legs)
    chain, dst = _neutron_chain(20, step=230.0)
    info = fsd.enforce_fuel_safety(chain, (0.0, 0.0, 0.0), dst, p, _scoop_fetch())[1]
    assert info["safe"] is False and info["scoop_stops"] == 0
    chain, dst = _neutron_chain(12, step=230.0)  # lands with ~1.8 t, under 3.2
    info = fsd.enforce_fuel_safety(chain, (0.0, 0.0, 0.0), dst, p, _scoop_fetch())[1]
    assert info["safe"] is True and info["scoop_stops"] == 0


def test_spansh_params_injection_flag_tracks_inject_mult():
    params = fsd.parse_loadout(COBRA_SLEF)
    off = fsd.spansh_params(params, 4.0, 1.0)
    on = fsd.spansh_params(params, 4.0, 2.0)
    assert off["use_injections_when_required"] is False
    assert on["use_injections_when_required"] is True


def test_is_scoopable_excludes_black_holes():
    # KGBFOAM main-sequence stars are scoopable, in bare, friendly and FDev forms.
    assert fsd.is_scoopable("K") is True
    assert fsd.is_scoopable("M (Red dwarf) Star") is True
    assert fsd.is_scoopable("A_BlueWhiteSuperGiant") is True
    assert fsd.is_scoopable("g") is True
    # A black hole starts with 'B' but is NOT a B-class star -> not scoopable.
    assert fsd.is_scoopable("Black Hole") is False
    assert fsd.is_scoopable("Supermassive Black Hole") is False
    # Non-scoopable classes.
    assert fsd.is_scoopable("N") is False          # neutron
    assert fsd.is_scoopable("D (White Dwarf)") is False
    assert fsd.is_scoopable("") is False
    assert fsd.is_scoopable(None) is False


def test_is_refuel_landing_covers_scoopable_and_inflight():
    # Plain scoopable primary.
    assert fsd.is_refuel_landing({"neutron_star": False, "spectral": "K"}) is True
    # Neutron with no companion -> not a refuel landing.
    assert fsd.is_refuel_landing({"neutron_star": True, "spectral": "N"}) is False
    # Neutron flagged with an in-system scoopable companion -> refuel landing.
    assert fsd.is_refuel_landing(
        {"neutron_star": True, "spectral": "N", "inflight_scoop": True}
    ) is True


def test_simulate_fuel_safe_when_neutrons_have_inflight_scoops():
    p = fsd.parse_loadout(COBRA_SLEF)  # ~10-jump tank
    # A 20-neutron chain strands on its own, but if every neutron carries a
    # scoopable companion you brim in-system each hop -> never strands.
    chain = []
    for i in range(20):
        chain.append({"distance_jumped": 60.0, "neutron_star": True,
                      "spectral": "N", "inflight_scoop": True})
    sim = fsd.simulate_fuel(chain, p)
    assert sim["stranded_at"] is None
    assert sim["refuels"] == 20
    assert sim["max_dry_jumps"] == 0


def test_enforce_fuel_safety_no_divert_when_neutrons_scoop_inflight():
    p = fsd.parse_loadout(COBRA_SLEF)
    legs, dst = _neutron_chain(20)  # would strand and force divert stops
    for leg in legs:
        leg["inflight_scoop"] = True  # each neutron refuels in-system
    new_legs, info = fsd.enforce_fuel_safety(
        legs, (0.0, 0.0, 0.0), dst, p, _scoop_fetch(), src_name="Start"
    )
    assert info["safe"] is True
    assert info["scoop_stops"] == 0          # no +2-jump diverts needed
    assert len(new_legs) == len(legs)        # chain untouched
    assert not any(j["system"] == "ScoopK" for j in new_legs)


def test_annotate_leg_fuel_tracks_burn_and_refuel():
    p = fsd.parse_loadout(COBRA_SLEF)  # tank 32, ~10 dry jumps
    # A scoopable landing that is NOT needed (destination reached with fuel to
    # spare) must NOT be flagged as a refuel (issue #165: no scooping when the
    # tank doesn't need it).
    legs = [
        _jump(40, neutron=True, spectral="N"),               # burns, no refuel
        _jump(40, neutron=False, spectral="K (Yellow) Star"),  # scoopable, but final
    ]
    fsd.annotate_leg_fuel(legs, p)
    assert legs[0]["fuel_used"] > 0 and legs[0]["must_refuel"] is False
    assert legs[0]["fuel_in_tank"] < p.tank_size          # declined after the burn
    assert legs[1]["must_refuel"] is False                 # arrival -> no need to top up


def test_annotate_leg_fuel_scoops_only_when_needed():
    p = fsd.parse_loadout(COBRA_SLEF)  # tank 32, ~3.2 fuel/jump -> ~10 dry jumps
    # Chain: a scoopable K star early (tank still high -> skip), then a long dry
    # neutron run that forces a top-up at the LAST scoopable before it, then more.
    legs = (
        [_jump(55, neutron=True, spectral="N")] * 3          # burn down
        + [_jump(50, neutron=False, spectral="K (Yellow) Star")]  # scoopable #1
        + [_jump(55, neutron=True, spectral="N")] * 2
        + [_jump(50, neutron=False, spectral="K (Yellow) Star")]  # scoopable #2
        + [_jump(55, neutron=True, spectral="N")] * 9        # long dry run after #2
    )
    fsd.annotate_leg_fuel(legs, p)
    refuels = [i for i, lg in enumerate(legs) if lg["must_refuel"]]
    # Scoopable #1 (index 3) is skippable (#2 is reachable); scoopable #2 (index 6)
    # IS needed because the 9-jump dry run after it would otherwise strand.
    assert 3 not in refuels
    assert 6 in refuels
    # The tank never shows a dry/negative value where we claimed it was safe.
    assert all(lg["fuel_in_tank"] >= -1e-6 for lg in legs)


def test_boosted_fuel_cost_matches_spansh_ledger():
    # Game-accurate boosted burn: supercharge divides the throw, the Guardian
    # booster's share is fuel-free proportionally (optimal-mass scaling).
    # Reference values are spansh's exact-plotter per-row ledger for the live
    # Caspian TH-10E (sol-beagle beam run, 2026-11-21), reproduced to ~0.01 t.
    loadout = (pathlib.Path(__file__).parent
               / "benchmarks/loadouts/caspian_th10e.json").read_text()
    p = fsd.parse_loadout(loadout)
    assert p is not None and p.range_boost == 10.5
    # 297.0 ly boosted hop at 145.0 t in the tank -> 2.00 t (was billed 6.8).
    assert abs(p.fuel_cost(297.0, 145.0, 6.0) - 2.00) < 0.05
    # 143.8 ly boosted hop at 103.7 t -> 0.30 t.
    assert abs(p.fuel_cost(143.8, 103.7, 6.0) - 0.30) < 0.05
    # A full-throw boosted hop still burns the max_fuel_per_jump cap.
    assert min(p.fuel_cost(529.3, 20.0, 6.0), p.max_fuel_per_jump) == p.max_fuel_per_jump
    # Default (no mult) keeps the normal-jump model: near-max jump ~= cap.
    near_max = p.jump_range(p.tank_size) - 0.5
    assert p.fuel_cost(near_max, p.tank_size) > p.max_fuel_per_jump * 0.9


def test_to_slef_wraps_bare_journal_loadout():
    # spansh's readLoadout rejects a header-less journal Loadout object with
    # "Could not parse ship config"; ship_build must be SLEF-wrapped.
    raw = ('{"timestamp":"2026-11-18T23:11:33Z","event":"Loadout",'
           '"Ship":"explorer_nx","UnladenMass":1199.8,'
           '"Modules":[{"Slot":"FrameShiftDrive",'
           '"Item":"int_hyperdrive_overcharge_size8_class5_overchargebooster_mkii"}]}')
    out = json.loads(fsd.to_slef(raw))
    assert isinstance(out, list) and "header" in out[0]
    assert out[0]["data"]["Ship"] == "explorer_nx"


def test_to_slef_passes_wrapped_and_garbage_through():
    assert fsd.to_slef(COBRA_SLEF) == COBRA_SLEF        # already SLEF
    assert fsd.to_slef("not json") == "not json"        # spansh shows its own error
    coriolis = '{"$schema":"https://coriolis.io/schemas/ship-loadout/4.json#"}'
    assert fsd.to_slef(coriolis) == coriolis            # coriolis path untouched


def test_spansh_params_has_exact_shape():
    p = fsd.parse_loadout(COBRA_SLEF)
    sp = fsd.spansh_params(p, supercharge=6)
    for key in ("base_mass", "fuel_multiplier", "fuel_power", "optimal_mass",
                "max_fuel_per_jump", "range_boost", "tank_size", "reserve_size",
                "internal_tank_size", "supercharge_multiplier", "use_supercharge"):
        assert key in sp
    assert sp["reserve_size"] == 0                 # folded into base_mass
    assert sp["supercharge_multiplier"] == 6
    assert sp["base_mass"] >= p.base_mass          # reserve (+cargo) folded in


def test_cargo_reduces_range_and_is_reported():
    p0 = fsd.parse_loadout(COBRA_SLEF)
    p6 = fsd.parse_loadout(COBRA_SLEF, cargo=6)
    assert p0.cargo == 0 and p6.cargo == 6
    # Cargo adds mass -> shorter range at the same fuel, costs more fuel per jump.
    assert p6.jump_range(32) < p0.jump_range(32)
    assert p6.fuel_cost(50, 32) > p0.fuel_cost(50, 32)
    s = fsd.ship_summary(p6)
    assert s["cargo"] == 6
    assert s["jump_range"] < fsd.ship_summary(p0)["jump_range"]


def test_ship_summary_fills_range_and_flags_scoop():
    p = fsd.parse_loadout(COBRA_SLEF)
    s = fsd.ship_summary(p)
    assert s["ok"] is True
    # Plots at the FULL-TANK range (always feasible), not the lightest max.
    assert abs(s["jump_range"] - 60.34) < 0.5
    assert abs(s["max_range_full"] - 60.34) < 0.5
    assert abs(s["max_range_light"] - 67.57) < 0.5  # lightest still shown
    assert s["tank_jumps"] == 10
    assert s["has_scoop"] is True


def test_detect_supercharge_caspian_variants():
    # EDSY names the Mk II drive with an _overchargebooster_mkii suffix; other
    # exports may only carry size8 (the Mk II is the game's only size-8 FSD).
    def slef(ship, item):
        return json.dumps([{"data": {"Ship": ship, "Modules": [
            {"Slot": "FrameShiftDrive", "Item": item}]}}])

    edsy = slef("explorer_nx",
                "int_hyperdrive_overcharge_size8_class5_overchargebooster_mkii")
    journalish = slef("Explorer_NX", "int_hyperdrive_overcharge_size8_class5")
    small_drive = slef("explorer_nx", "int_hyperdrive_overcharge_size7_class5")
    cobra = slef("cobramkv", "int_hyperdrive_overcharge_size4_class5")

    assert fsd.detect_supercharge(edsy) == 6.0
    assert fsd.detect_supercharge(journalish) == 6.0   # size8 on a Caspian
    assert fsd.detect_supercharge(small_drive) == 4.0  # ordinary drive fitted
    assert fsd.detect_supercharge(cobra) == 4.0        # size8 rule is NX-only
    assert fsd.detect_supercharge("not json") == 4.0
    assert fsd.detect_supercharge(None) == 4.0


# --- in-path refuel waiver (2026-11-23: accurate divert margin + floor policy) ---

SIDEWINDER_SLEF = (
    pathlib.Path(__file__).parent / "benchmarks" / "loadouts"
    / "sidewinder_bobofloraline.slef"
).read_text()


def _sw_leg(name, x, dist, typ="boost", neut=True, spectral="N", scoop_comp=False):
    leg = {"type": typ, "system": name, "id64": None, "spectral": spectral,
           "x": x, "y": 0.0, "z": 0.0, "neutron_star": neut,
           "distance_jumped": dist, "distance_left": 0.0}
    if scoop_comp:
        leg["inflight_scoop"] = True
    return leg


def _sw_enforce(legs):
    p = fsd.parse_loadout(SIDEWINDER_SLEF)  # 4 t tank, range 48.61: worst case

    def fetch(pos, radius):
        return [(pos[0] + 2.0, 1.0, 0.0, "DivertK",
                 "K (Yellow-Orange) Star", None)]

    return fsd.enforce_fuel_safety(
        legs, (0.0, 0.0, 0.0), (940.0, 0.0, 0.0), p, fetch, boost_mult=4.0)


def test_enforcer_waives_reserve_for_reachable_in_path_refuel():
    # Margin dips below the one-jump reserve but the planned in-path scoop is
    # reachable holding the quarter-jump floor -> no divert-and-return (the
    # 2-jump out-and-back a 4 t Sidewinder got on every cycle, 2026-11-22).
    legs = [_sw_leg("A", 31, 31.3, typ="regular"), _sw_leg("B", 222, 191.1),
            _sw_leg("C", 411, 189.4), _sw_leg("D", 598, 186.4),
            _sw_leg("E", 755, 157.0, scoop_comp=True), _sw_leg("F", 940, 185.0)]
    out, info = _sw_enforce(legs)
    assert info["scoop_stops"] == 0 and len(out) == len(legs)


def test_enforcer_keeps_divert_when_floor_would_break():
    # Same shape but the refuel arrival would be ~0.12 t (< quarter-jump floor):
    # the divert is genuinely needed and stays.
    legs = [_sw_leg("A", 31, 31.3, typ="regular"), _sw_leg("B", 222, 191.1),
            _sw_leg("C", 411, 189.4), _sw_leg("D", 598, 186.4),
            _sw_leg("E", 787, 189.2, scoop_comp=True), _sw_leg("F", 940, 155.8)]
    out, info = _sw_enforce(legs)
    assert info["scoop_stops"] == 1 and len(out) == len(legs) + 2


def test_enforcer_keeps_strict_reserve_in_scoopless_space():
    # No refuel landing anywhere ahead: the full one-jump reserve still gates
    # (divert now while a scoopable is in range) -- the anti-stranding guarantee.
    legs = [_sw_leg("A", 31, 31.3, typ="regular"), _sw_leg("B", 222, 191.1),
            _sw_leg("C", 411, 189.4), _sw_leg("D", 598, 186.4),
            _sw_leg("E", 787, 189.2), _sw_leg("F", 940, 155.8)]
    out, info = _sw_enforce(legs)
    assert info["scoop_stops"] >= 1
