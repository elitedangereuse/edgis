//! Native port of `routing._graph_search_range` (the B2 range-growth fuel-aware
//! neutron A*). Faithful to the Python semantics: per-resource reach growth,
//! same-r dominance, boost-neighbour prefix within the resource's reach, entry
//! neutrons, tail-to-dst, gap edges, blacklist + bad zones, and parent
//! reconstruction returning the GLOBAL-id neutron sequence.
//!
//! The optimal JUMP COUNT is identical to Python; the exact tie-broken path may
//! differ because the neighbour-query order (kiddo vs scipy cKDTree) differs,
//! which never changes the min-jumps value. The caller realizes the returned
//! sequence, so an equivalent optimal path is all that matters.
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::time::Instant;

use kiddo::{KdTree, SquaredEuclidean};
use numpy::ndarray::{Array2, ArrayView2};
use numpy::{PyReadonlyArray1, PyReadonlyArray2};
use ordered_float::OrderedFloat;
use pyo3::prelude::*;

const GAP_RADII_J: [f64; 3] = [8.0, 16.0, 32.0];

#[inline]
fn boosted_jumps(d: f64, j: f64, boost: f64) -> i64 {
    if d <= boost {
        1
    } else {
        1 + ((d - boost) / j).ceil() as i64
    }
}

struct Edges {
    ms: Vec<u32>,
    dm: Vec<f64>,
    scoop: Vec<bool>,
    // gap edges: (node, cost, dist)
    gap: Vec<(u32, i64, f64)>,
    // tail to DST: (cost, dist)
    tail: Option<(i64, f64)>,
}

/// Core search. Returns (sequence, dst_g jump count, pops). sequence is None on
/// timeout / no route (dst_g == -1, pops still reported).
#[allow(clippy::too_many_arguments)]
fn search_core(
    cc: ArrayView2<f64>,
    scoop_u8: &[u8],
    cand: &[i64],
    sv: &[f64],
    dv: &[f64],
    jump_range: f64,
    entry_r: f64,
    gap_k: usize,
    reach_by_r: &[f64],
    boost_mult: f64,
    time_budget_s: f64,
    bl: &HashSet<(i64, i64)>,
    badzones: &[(f64, f64, f64, f64)],
    // B1 fuel search (fixed reach) uses PREFIX-MIN dominance: a label is dropped
    // when any lower-or-equal resource reaches the node in no more jumps. B2 range
    // growth uses SAME-r only (a fuller tank has shorter reach, so it cannot
    // dominate an emptier one). Both find the same min-jumps; prefix-min keeps the
    // (node x fuel) front a small anti-chain, so B1 stays fast on the full corridor.
    prefix_min: bool,
    // Flip-honest edge costs for a REVERSED (dst->src) search the caller realizes
    // src->dst. Supercharge is not direction-symmetric: a boost is available when
    // the FLOWN jump LEAVES a neutron. So flipped, the ENTRY edge (src->neutron m)
    // is a flown boosted arrival (boosted_jumps) and the TAIL edge (u->dst) is a
    // flown plain departure from the source (ceil(d/J)) -- the swap of the two
    // analytic edge costs vs the unflipped search. Boost/gap edges are unchanged.
    // Mirrors routing._graph_search / _graph_search_fuel's flip note (Blaa Eork ->
    // Lave 14 -> 9). B2 range never flips (always passes false).
    flip: bool,
    // Plain ship-agnostic min-jumps (routing._graph_search): no fuel dimension at
    // all. Verified identical jump count to the fuel search with a non-binding tank,
    // but with a SINGLE resource slot (r pinned at 0, every boost costs 1, no dry
    // penalty, no scoop reset) so memory is O(n), not O(n*tank). reach_by_r[0] is
    // the fixed boost reach (boost_mult * J).
    no_fuel: bool,
    // Weighted A* heuristic multiplier. 1.0 = admissible (optimal). > 1.0 inflates
    // the heuristic so the A* explores a NARROWER frontier -- used only for the
    // coarse seed (it just seeds the thin corridor, so a path within ~W x optimal is
    // fine, and on a dense full corridor the frontier collapse is a huge speedup:
    // W=1.1 cut 174k pops -> 34k, 41s -> 6.7s, for ~+1 jump the B2 final absorbs).
    // The fuel-aware final search passes 1.0 to stay optimal.
    heur_weight: f64,
) -> (Option<Vec<i64>>, i64, u64) {
    let n = cand.len();
    let j = jump_range;
    let boost = boost_mult * j;
    let t: usize = reach_by_r.len();
    let reach_max = reach_by_r.iter().cloned().fold(0.0_f64, f64::max);
    // Does the boost reach grow with the fuel resource (B2), or is it fixed (B1 /
    // plain)? When fixed, EVERY neighbour within reach_max is a valid cost-1 boost,
    // so the per-node boost edges need no distance order -- skipping the sort is the
    // difference between the dense full-corridor coarse taking ~85 s and ~seconds
    // (it was sorting tens of thousands of neighbours per node for nothing). Only
    // B2 needs the sorted prefix, to cut neighbours at the resource-dependent reach.
    let reach_varies = reach_by_r
        .iter()
        .any(|&x| (x - reach_by_r[0]).abs() > 1e-9);
    let sv3 = [sv[0], sv[1], sv[2]];
    let dv3 = [dv[0], dv[1], dv[2]];
    let straight = {
        let dx = sv3[0] - dv3[0];
        let dy = sv3[1] - dv3[1];
        let dz = sv3[2] - dv3[2];
        (dx * dx + dy * dy + dz * dz).sqrt()
    };

    let has_zones = !badzones.is_empty();
    let zone_ok = |pa: &[f64; 3], pb: &[f64; 3]| -> bool {
        if !has_zones {
            return true;
        }
        let mid = [
            (pa[0] + pb[0]) * 0.5,
            (pa[1] + pb[1]) * 0.5,
            (pa[2] + pb[2]) * 0.5,
        ];
        badzones.iter().all(|&(cx, cy, cz, r)| {
            let dx = mid[0] - cx;
            let dy = mid[1] - cy;
            let dz = mid[2] - cz;
            (dx * dx + dy * dy + dz * dz).sqrt() >= r
        })
    };

    // Per-node coords, dst distances, heuristic. Scoop as bool.
    let coord: Vec<[f64; 3]> = (0..n).map(|i| [cc[[i, 0]], cc[[i, 1]], cc[[i, 2]]]).collect();
    let scoop: Vec<bool> = scoop_u8.iter().map(|&b| b != 0).collect();
    let dd: Vec<f64> = coord
        .iter()
        .map(|c| {
            let dx = c[0] - dv3[0];
            let dy = c[1] - dv3[1];
            let dz = c[2] - dv3[2];
            (dx * dx + dy * dy + dz * dz).sqrt()
        })
        .collect();
    let hv: Vec<i64> = if reach_max > 0.0 {
        dd.iter()
            .map(|&x| (x / reach_max * heur_weight).ceil() as i64)
            .collect()
    } else {
        vec![0; n]
    };

    // kd-tree over corridor neutrons.
    let mut tree: KdTree<f64, 3> = KdTree::new();
    for (i, c) in coord.iter().enumerate() {
        tree.add(c, i as u64);
    }

    let src = n;
    let dst = n + 1;
    let big: i64 = i64::MAX / 4;
    let slots = if no_fuel { 1 } else { t + 1 };
    let mut best = vec![big; (n + 2) * slots];
    // parent per (node, r); (-1,-1) == unset.
    let mut par: Vec<(i32, i32)> = vec![(-1, -1); (n + 2) * slots];
    let idx = |node: usize, r: usize| node * slots + r;

    let mut edges: Vec<Option<Edges>> = Vec::with_capacity(n);
    for _ in 0..n {
        edges.push(None);
    }

    let mut heap: BinaryHeap<Reverse<(i64, i64, OrderedFloat<f64>, u64, usize, usize)>> =
        BinaryHeap::new();
    let mut order: u64 = 0;

    macro_rules! relax {
        ($m:expr, $cg:expr, $cr:expr, $cd:expr, $pnode:expr, $pr:expr) => {{
            let m: usize = $m;
            let cg: i64 = $cg;
            let cr: usize = $cr;
            // Dominated iff an equal-or-better label already reaches m: same-r for
            // B2, prefix-min over resources 0..=cr for B1.
            let dominated = if prefix_min {
                let base = m * slots;
                let mut pm = i64::MAX;
                for rr in 0..=cr {
                    if best[base + rr] < pm {
                        pm = best[base + rr];
                    }
                }
                pm <= cg
            } else {
                best[idx(m, cr)] <= cg
            };
            if !dominated {
                best[idx(m, cr)] = cg;
                par[idx(m, cr)] = ($pnode as i32, $pr as i32);
                let h = if m >= n { 0 } else { hv[m] };
                heap.push(Reverse((cg + h, cg, OrderedFloat($cd), order, m, cr)));
                order += 1;
            }
        }};
    }

    best[idx(src, 0)] = 0;
    heap.push(Reverse((0, 0, OrderedFloat(0.0), order, src, 0)));
    order += 1;

    let start = Instant::now();
    let mut dst_r: Option<usize> = None;
    let mut dst_g: i64 = -1;
    let mut pops: u64 = 0;

    while let Some(Reverse((_f, g, cd, _o, u, r))) = heap.pop() {
        if u == dst {
            dst_r = Some(r);
            dst_g = g;
            break;
        }
        if u < n {
            if best[idx(u, r)] < g {
                continue;
            }
            // Prefix-min (B1): a lower resource now reaches u in no more jumps.
            if prefix_min && r > 0 {
                let base = u * slots;
                let mut pm = i64::MAX;
                for rr in 0..r {
                    if best[base + rr] < pm {
                        pm = best[base + rr];
                    }
                }
                if pm <= g {
                    continue;
                }
            }
        }
        pops += 1;
        // Deadline check every 4096 real pops.
        if pops & 0xFFF == 0 && start.elapsed().as_secs_f64() > time_budget_s {
            return (None, -1, pops);
        }
        let cd = cd.0;

        if u == src {
            if !bl.contains(&(-1, -2)) && zone_ok(&sv3, &dv3) {
                relax!(dst, g + (straight / j).ceil() as i64, 0, straight, src, 0usize);
            }
            if n > 0 {
                for e in tree.within_unsorted::<SquaredEuclidean>(&sv3, entry_r * entry_r) {
                    let m = e.item as usize;
                    if bl.contains(&(-1, cand[m])) || !zone_ok(&sv3, &coord[m]) {
                        continue;
                    }
                    let dm = e.distance.sqrt();
                    // flipped: flown boosted arrival leaving neutron m; else plain src departure
                    let cost = if flip {
                        boosted_jumps(dm, j, boost)
                    } else {
                        ((dm / j).ceil() as i64).max(1)
                    };
                    relax!(m, g + cost, 0, dm, src, 0usize);
                }
            }
            continue;
        }

        // Build / fetch memoized edges for u.
        if edges[u].is_none() {
            let cu = coord[u];
            let mut ms = Vec::new();
            let mut dm = Vec::new();
            let mut sc = Vec::new();
            if reach_varies {
                // B2: keep neighbours distance-sorted so relax can take the prefix
                // within reach_by_r[r] (range growth).
                let mut nn = tree.within::<SquaredEuclidean>(&cu, reach_max * reach_max);
                nn.sort_by(|a, b| a.distance.partial_cmp(&b.distance).unwrap());
                for e in nn {
                    let m = e.item as usize;
                    if m != u {
                        ms.push(m as u32);
                        dm.push(e.distance.sqrt());
                        sc.push(scoop[m]);
                    }
                }
            } else {
                // B1 / plain: fixed reach, every neighbour is a valid cost-1 boost;
                // no order needed, so skip the sort (within_unsorted is O(k)).
                for e in tree.within_unsorted::<SquaredEuclidean>(&cu, reach_max * reach_max) {
                    let m = e.item as usize;
                    if m != u {
                        ms.push(m as u32);
                        dm.push(e.distance.sqrt());
                        sc.push(scoop[m]);
                    }
                }
            }
            // gap edges: only when no forward boost neighbour exists.
            let forward = ms.iter().any(|&m| dd[m as usize] < dd[u] - 1e-6);
            let mut gap: Vec<(u32, i64, f64)> = Vec::new();
            if !forward {
                for &mult in GAP_RADII_J.iter() {
                    let near: Vec<u64> = tree
                        .within_unsorted::<SquaredEuclidean>(&cu, (mult * j) * (mult * j))
                        .into_iter()
                        .map(|e| e.item)
                        .filter(|&mi| dd[mi as usize] < dd[u] - 1e-6)
                        .collect();
                    if near.is_empty() {
                        continue;
                    }
                    let mut nd: Vec<(u64, f64)> = near
                        .iter()
                        .map(|&mi| {
                            let c = coord[mi as usize];
                            let dx = c[0] - cu[0];
                            let dy = c[1] - cu[1];
                            let dz = c[2] - cu[2];
                            (mi, (dx * dx + dy * dy + dz * dz).sqrt())
                        })
                        .collect();
                    // Deterministic (distance, then neighbour index) so the gap_k
                    // truncation picks the SAME subset as python's lexsort -> the
                    // native gap graph is identical, not just same-set-different-order
                    // (closes the +8 native-vs-python drift on bridge-heavy routes).
                    nd.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap().then(a.0.cmp(&b.0)));
                    let mut got = false;
                    for &(mi, dist) in nd.iter().take(gap_k) {
                        let m = mi as usize;
                        if bl.contains(&(cand[u], cand[m])) {
                            continue;
                        }
                        if !zone_ok(&cu, &coord[m]) {
                            continue;
                        }
                        gap.push((mi as u32, boosted_jumps(dist, j, boost), dist));
                        got = true;
                    }
                    if got {
                        break;
                    }
                }
            }
            let tail = if !bl.contains(&(cand[u], -2)) && zone_ok(&cu, &dv3) {
                // flipped: flown plain departure from the source; else boosted arrival
                let tc = if flip {
                    ((dd[u] / j).ceil() as i64).max(1)
                } else {
                    boosted_jumps(dd[u], j, boost)
                };
                Some((tc, dd[u]))
            } else {
                None
            };
            edges[u] = Some(Edges { ms, dm, scoop: sc, gap, tail });
        }
        let e = edges[u].as_ref().unwrap();

        if let Some((tcost, tdist)) = e.tail {
            relax!(dst, g + tcost, 0, cd + tdist, u, r);
        }
        if !e.ms.is_empty() {
            let (reach, step, dry) = if no_fuel {
                (reach_by_r[0], 1i64, false) // plain: fixed boost reach, cost 1, never dry
            } else if r >= t {
                (reach_by_r[0], 3i64, true)
            } else {
                (reach_by_r[r], 1i64, false)
            };
            // B2: sorted dm -> prefix within the (grown) reach. B1/plain: dm is
            // unsorted but reach is fixed at reach_max, so every neighbour qualifies.
            let k = if reach_varies {
                e.dm.partition_point(|&x| x <= reach)
            } else {
                e.ms.len()
            };
            let cg = g + step;
            for i in 0..k {
                let m = e.ms[i] as usize;
                let nr = if no_fuel {
                    0
                } else if e.scoop[i] {
                    0
                } else if dry {
                    1
                } else {
                    r + 1
                };
                relax!(m, cg, nr, cd + e.dm[i], u, r);
            }
        }
        // gap edges copied out to avoid borrow conflict with relax! (mutates par/best only)
        let gaps: Vec<(u32, i64, f64)> = e.gap.clone();
        for (m, cost, gdm) in gaps {
            relax!(m as usize, g + cost, 0, cd + gdm, u, r);
        }
    }

    let dst_r = match dst_r {
        Some(r) => r,
        None => return (None, -1, pops),
    };

    // Reconstruct: walk parents from (DST, dst_r) to SRC, collecting global ids.
    let mut seq: Vec<i64> = Vec::new();
    let mut node = dst;
    let mut r = dst_r;
    loop {
        let (pnode, pr) = par[idx(node, r)];
        if pnode < 0 {
            break;
        }
        if node < n {
            seq.push(cand[node]);
        }
        node = pnode as usize;
        r = pr as usize;
    }
    seq.reverse();
    (Some(seq), dst_g, pops)
}

/// Marshal numpy inputs then call the shared core. Shared by both wrappers.
///
/// Copies the buffers under the GIL, then releases it for the search: the
/// kernel runs for seconds and the API is one single-process event loop, so
/// holding the GIL here would stall every other request for the whole solve.
/// The copies are a few MB at most, trivial next to the search itself.
#[allow(clippy::too_many_arguments)]
fn run<'py>(
    py: Python<'py>,
    cc: PyReadonlyArray2<'py, f64>,
    scoopable: PyReadonlyArray1<'py, u8>,
    cand: PyReadonlyArray1<'py, i64>,
    sv: PyReadonlyArray1<'py, f64>,
    dv: PyReadonlyArray1<'py, f64>,
    jump_range: f64,
    entry_r: f64,
    gap_k: usize,
    reach_by_r: Vec<f64>,
    boost_mult: f64,
    time_budget_s: f64,
    blacklist: Vec<(i64, i64)>,
    badzones: Vec<(f64, f64, f64, f64)>,
    prefix_min: bool,
    flip: bool,
    no_fuel: bool,
    heur_weight: f64,
) -> PyResult<(Option<Vec<i64>>, i64, u64)> {
    let cc_o: Array2<f64> = cc.as_array().to_owned();
    let scoop_o: Vec<u8> = scoopable.as_slice()?.to_vec();
    let cand_o: Vec<i64> = cand.as_slice()?.to_vec();
    let sv_o: Vec<f64> = sv.as_slice()?.to_vec();
    let dv_o: Vec<f64> = dv.as_slice()?.to_vec();
    let bl: HashSet<(i64, i64)> = blacklist.into_iter().collect();
    Ok(py.detach(move || {
        search_core(
            cc_o.view(),
            &scoop_o,
            &cand_o,
            &sv_o,
            &dv_o,
            jump_range,
            entry_r,
            gap_k,
            &reach_by_r,
            boost_mult,
            time_budget_s,
            &bl,
            &badzones,
            prefix_min,
            flip,
            no_fuel,
            heur_weight,
        )
    }))
}

/// Production entry point: the GLOBAL-id neutron sequence, or None (timeout / no
/// route). Releases the GIL for the duration of the search.
#[allow(clippy::too_many_arguments)]
#[pyfunction]
fn graph_search_range<'py>(
    py: Python<'py>,
    cc: PyReadonlyArray2<'py, f64>,
    scoopable: PyReadonlyArray1<'py, u8>,
    cand: PyReadonlyArray1<'py, i64>,
    sv: PyReadonlyArray1<'py, f64>,
    dv: PyReadonlyArray1<'py, f64>,
    jump_range: f64,
    entry_r: f64,
    gap_k: usize,
    reach_by_r: Vec<f64>,
    boost_mult: f64,
    time_budget_s: f64,
    blacklist: Vec<(i64, i64)>,
    badzones: Vec<(f64, f64, f64, f64)>,
) -> PyResult<Option<Vec<i64>>> {
    let (seq, _g, _p) = run(
        py, cc, scoopable, cand, sv, dv, jump_range, entry_r, gap_k, reach_by_r,
        boost_mult, time_budget_s, blacklist, badzones, false, false, false, 1.0,
    )?;
    Ok(seq)
}

/// Debug/parity entry point: (sequence, dst_g jump count, pops).
#[allow(clippy::too_many_arguments)]
#[pyfunction]
fn graph_search_range_debug<'py>(
    py: Python<'py>,
    cc: PyReadonlyArray2<'py, f64>,
    scoopable: PyReadonlyArray1<'py, u8>,
    cand: PyReadonlyArray1<'py, i64>,
    sv: PyReadonlyArray1<'py, f64>,
    dv: PyReadonlyArray1<'py, f64>,
    jump_range: f64,
    entry_r: f64,
    gap_k: usize,
    reach_by_r: Vec<f64>,
    boost_mult: f64,
    time_budget_s: f64,
    blacklist: Vec<(i64, i64)>,
    badzones: Vec<(f64, f64, f64, f64)>,
) -> PyResult<(Option<Vec<i64>>, i64, u64)> {
    run(
        py, cc, scoopable, cand, sv, dv, jump_range, entry_r, gap_k, reach_by_r,
        boost_mult, time_budget_s, blacklist, badzones, false, false, false, 1.0,
    )
}

/// B1 fuel entry point. Same contract as graph_search_range but a FIXED reach
/// (boost_mult * jump_range at every fuel level) over `tank_jumps` resource
/// levels, with prefix-min dominance. The GLOBAL-id neutron sequence, or None.
#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (cc, scoopable, cand, sv, dv, jump_range, entry_r, gap_k, tank_jumps, boost_mult, time_budget_s, blacklist, badzones, flip=false, no_fuel=false, heur_weight=1.0))]
fn graph_search_fuel<'py>(
    py: Python<'py>,
    cc: PyReadonlyArray2<'py, f64>,
    scoopable: PyReadonlyArray1<'py, u8>,
    cand: PyReadonlyArray1<'py, i64>,
    sv: PyReadonlyArray1<'py, f64>,
    dv: PyReadonlyArray1<'py, f64>,
    jump_range: f64,
    entry_r: f64,
    gap_k: usize,
    tank_jumps: usize,
    boost_mult: f64,
    time_budget_s: f64,
    blacklist: Vec<(i64, i64)>,
    badzones: Vec<(f64, f64, f64, f64)>,
    flip: bool,
    no_fuel: bool,
    heur_weight: f64,
) -> PyResult<Option<Vec<i64>>> {
    let reach_by_r = vec![boost_mult * jump_range; tank_jumps];
    let (seq, _g, _p) = run(
        py, cc, scoopable, cand, sv, dv, jump_range, entry_r, gap_k, reach_by_r,
        boost_mult, time_budget_s, blacklist, badzones, true, flip, no_fuel, heur_weight,
    )?;
    Ok(seq)
}

/// Debug/parity entry point for B1: (sequence, dst_g jump count, pops).
#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (cc, scoopable, cand, sv, dv, jump_range, entry_r, gap_k, tank_jumps, boost_mult, time_budget_s, blacklist, badzones, flip=false, no_fuel=false, heur_weight=1.0))]
fn graph_search_fuel_debug<'py>(
    py: Python<'py>,
    cc: PyReadonlyArray2<'py, f64>,
    scoopable: PyReadonlyArray1<'py, u8>,
    cand: PyReadonlyArray1<'py, i64>,
    sv: PyReadonlyArray1<'py, f64>,
    dv: PyReadonlyArray1<'py, f64>,
    jump_range: f64,
    entry_r: f64,
    gap_k: usize,
    tank_jumps: usize,
    boost_mult: f64,
    time_budget_s: f64,
    blacklist: Vec<(i64, i64)>,
    badzones: Vec<(f64, f64, f64, f64)>,
    flip: bool,
    no_fuel: bool,
    heur_weight: f64,
) -> PyResult<(Option<Vec<i64>>, i64, u64)> {
    let reach_by_r = vec![boost_mult * jump_range; tank_jumps];
    run(
        py, cc, scoopable, cand, sv, dv, jump_range, entry_r, gap_k, reach_by_r,
        boost_mult, time_budget_s, blacklist, badzones, true, flip, no_fuel, heur_weight,
    )
}

/// Full-galaxy sparse CSR graph for the experimental fullgraph engine: the
/// distance-stratified sparsifier built by feeders/build_sparse_neutron_graph.py
/// (symmetrized; node i == row i of the neutron index). Cached per process after
/// the first call: the arrays must be COPIED out of numpy to release the GIL for
/// the search (same reason `run` copies), and at ~1.4 GB that copy must happen
/// once, not per query. Keyed by the indptr data pointer + length so a reloaded
/// (new) graph replaces the cache.
struct CsrGraph {
    indptr: Vec<i64>,
    idx: Vec<i32>,
    dist_dly: Vec<u16>,
    coords: Vec<[f64; 3]>,
}

/// Borrowed view the search cores run over: backed either by the in-RAM copy
/// (legacy array path) or by mmap'd .npy sidecars (one page-cache copy shared
/// by every worker on the box -- the in-RAM copies were ~3.7 GB PER PROCESS
/// and stacked up to an out-of-memory incident on the shared DB host).
struct GraphView<'a> {
    indptr: &'a [i64],
    idx: &'a [i32],
    dist_dly: &'a [u16],
    coords: &'a [[f64; 3]],
}

impl CsrGraph {
    fn view(&self) -> GraphView<'_> {
        GraphView {
            indptr: &self.indptr,
            idx: &self.idx,
            dist_dly: &self.dist_dly,
            coords: &self.coords,
        }
    }
}

/// A single mmap'd .npy array. Minimal parser: we only read files our own
/// feeder wrote (little-endian, C-order), but magic/dtype/alignment are checked
/// so a wrong or corrupt file fails loudly instead of misreading.
struct NpyMmap {
    map: memmap2::Mmap,
    data_off: usize,
    len: usize,
}

fn npy_open(path: &str, descr: &str, itemsize: usize) -> Result<NpyMmap, String> {
    let f = std::fs::File::open(path).map_err(|e| format!("{path}: {e}"))?;
    let map = unsafe { memmap2::Mmap::map(&f) }.map_err(|e| format!("{path}: {e}"))?;
    if map.len() < 12 || &map[0..6] != b"\x93NUMPY" {
        return Err(format!("{path}: not an npy file"));
    }
    let (hlen, hoff) = match map[6] {
        1 => (u16::from_le_bytes([map[8], map[9]]) as usize, 10usize),
        2 | 3 => (
            u32::from_le_bytes([map[8], map[9], map[10], map[11]]) as usize,
            12usize,
        ),
        v => return Err(format!("{path}: unsupported npy version {v}")),
    };
    let header = std::str::from_utf8(&map[hoff..hoff + hlen])
        .map_err(|_| format!("{path}: bad npy header"))?;
    if !header.contains(descr) {
        return Err(format!("{path}: expected dtype {descr}, header: {header}"));
    }
    if header.contains("'fortran_order': True") {
        return Err(format!("{path}: fortran order unsupported"));
    }
    let data_off = hoff + hlen;
    if data_off % itemsize != 0 {
        return Err(format!("{path}: data offset {data_off} misaligned"));
    }
    let len = (map.len() - data_off) / itemsize;
    Ok(NpyMmap { map, data_off, len })
}

impl NpyMmap {
    /// Safety: caller guarantees T matches the checked dtype/itemsize.
    unsafe fn slice<T>(&self) -> &[T] {
        std::slice::from_raw_parts(
            self.map[self.data_off..].as_ptr() as *const T,
            self.len,
        )
    }
}

struct MmapStore {
    indptr: NpyMmap,
    idx: NpyMmap,
    dist: NpyMmap,
    coords: NpyMmap,
}

impl MmapStore {
    fn view(&self) -> GraphView<'_> {
        unsafe {
            GraphView {
                indptr: self.indptr.slice::<i64>(),
                idx: self.idx.slice::<i32>(),
                dist_dly: self.dist.slice::<u16>(),
                coords: std::slice::from_raw_parts(
                    self.coords.map[self.coords.data_off..].as_ptr() as *const [f64; 3],
                    self.coords.len / 3,
                ),
            }
        }
    }
}

static MMAP_CACHE: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<MmapStore>>>,
> = std::sync::OnceLock::new();

static CSR_CACHE: std::sync::OnceLock<std::sync::Mutex<Option<(usize, usize, std::sync::Arc<CsrGraph>)>>> =
    std::sync::OnceLock::new();

/// Multi-source / multi-target A* over the sparse CSR graph. Unit cost per
/// boosted hop; edges longer than the boosted reach cost an optimistic regular
/// chain (same `boosted_jumps` model as the corridor engine's gap edges).
/// `srcs`/`dsts` carry per-candidate entry/exit jump costs (source attachment is
/// an unboosted chain; exit leaves a neutron, so the caller prices it boosted).
/// Returns (backbone node sequence, total jump cost incl. entry+exit, pops), or
/// (None, -1, pops) on timeout / no route.
#[pyfunction]
#[pyo3(signature = (indptr, idx, dist_dly, coords, srcs, dsts, jump_range, boost_mult, time_budget_s, allowed=None, scoop=None, tank_jumps=0))]
#[allow(clippy::too_many_arguments)]
fn csr_search<'py>(
    py: Python<'py>,
    indptr: PyReadonlyArray1<'py, i64>,
    idx: PyReadonlyArray1<'py, i32>,
    dist_dly: PyReadonlyArray1<'py, u16>,
    coords: PyReadonlyArray2<'py, f64>,
    srcs: Vec<(usize, f64)>,
    dsts: Vec<(usize, f64)>,
    jump_range: f64,
    boost_mult: f64,
    time_budget_s: f64,
    // Per-request node usability (0 = never board/route through this node;
    // e.g. companion neutrons beyond the request's supercruise cap, or
    // permit-locked systems). The graph cache is topology-only, so this stays
    // a per-call argument.
    allowed: Option<PyReadonlyArray1<'py, u8>>,
    // Fuel mode (Phase 2): per-node scoopable flag + tank capacity in boosted
    // jumps. Mirrors the corridor B1 model exactly: resource r = boosted jumps
    // since the last refuel; a scoopable landing resets r = 0; a hop at r >= T
    // is dry and costs 3 (the +2 out-and-back divert folded in) landing at
    // r = 1; chain edges reset r = 0 (a multi-jump regular chain passes
    // main-sequence stars, like the corridor's gap edges); prefix-min
    // dominance. tank_jumps == 0 or no scoop array = plain min-jumps.
    scoop: Option<PyReadonlyArray1<'py, u8>>,
    tank_jumps: usize,
) -> PyResult<(Option<Vec<usize>>, f64, u64)> {
    let allowed_o: Option<Vec<u8>> = match &allowed {
        Some(a) => Some(a.as_slice()?.to_vec()),
        None => None,
    };
    let scoop_o: Option<Vec<u8>> = match &scoop {
        Some(s) => Some(s.as_slice()?.to_vec()),
        None => None,
    };
    let key = (indptr.as_slice()?.as_ptr() as usize, indptr.len()?);
    let cache = CSR_CACHE.get_or_init(|| std::sync::Mutex::new(None));
    let graph = {
        let mut guard = cache.lock().unwrap();
        match guard.as_ref() {
            Some((p, l, g)) if (*p, *l) == key => g.clone(),
            _ => {
                let cc = coords.as_array();
                let n = cc.shape()[0];
                let mut co = Vec::with_capacity(n);
                for i in 0..n {
                    co.push([cc[[i, 0]], cc[[i, 1]], cc[[i, 2]]]);
                }
                let g = std::sync::Arc::new(CsrGraph {
                    indptr: indptr.as_slice()?.to_vec(),
                    idx: idx.as_slice()?.to_vec(),
                    dist_dly: dist_dly.as_slice()?.to_vec(),
                    coords: co,
                });
                *guard = Some((key.0, key.1, g.clone()));
                g
            }
        }
    };
    Ok(py.detach(move || {
        let view = graph.view();
        match (&scoop_o, tank_jumps) {
            (Some(sc), t) if t >= 1 => csr_search_fuel_core(
                &view,
                &srcs,
                &dsts,
                jump_range,
                boost_mult,
                time_budget_s,
                allowed_o.as_deref(),
                sc,
                t,
                None,
            ),
            _ => csr_search_core(
                &view,
                &srcs,
                &dsts,
                jump_range,
                boost_mult,
                time_budget_s,
                allowed_o.as_deref(),
                None,
            ),
        }
    }))
}

/// Density-grid jumps-to-go heuristic (the trick Spansh's exact plotter uses:
/// a coarse density grid + a quick per-query Dijkstra ordering the search by
/// estimated REMAINING JUMPS, not straight-line distance). The geometric
/// dist/boost heuristic is density-blind: it under-estimates through sparse
/// regions (frontier explosion toward sparse goals) and gives no ordering
/// signal inside the dense core (everything looks equidistant -> the Sol->SgrA
/// budget exhaustion). Here: entering a cell that CONTAINS neutrons costs its
/// center-distance at the boosted reach; entering an EMPTY cell costs it at the
/// unboosted range (regular chaining) -- that asymmetry is the density signal.
struct HGrid {
    gd: Vec<f32>,
    dims: [usize; 3],
    origin: [f64; 3],
    cell: f64,
}

impl HGrid {
    #[inline]
    fn at(&self, p: &[f64; 3]) -> Option<f32> {
        let ix = ((p[0] - self.origin[0]) / self.cell) as isize;
        let iy = ((p[1] - self.origin[1]) / self.cell) as isize;
        let iz = ((p[2] - self.origin[2]) / self.cell) as isize;
        if ix < 0 || iy < 0 || iz < 0 {
            return None;
        }
        let (ix, iy, iz) = (ix as usize, iy as usize, iz as usize);
        if ix >= self.dims[0] || iy >= self.dims[1] || iz >= self.dims[2] {
            return None;
        }
        let v = self.gd[(ix * self.dims[1] + iy) * self.dims[2] + iz];
        if v.is_finite() { Some(v) } else { None }
    }
}

fn grid_jumps_to_go(
    counts: &[u16],
    dims: [usize; 3],
    origin: [f64; 3],
    cell: f64,
    seeds: &[[f64; 3]],
    jump_range: f64,
    boost: f64,
) -> HGrid {
    let total = dims[0] * dims[1] * dims[2];
    let mut gd = vec![f32::INFINITY; total];
    // 26-neighbourhood with per-offset center distances.
    let mut offs: Vec<(isize, isize, isize, f64)> = Vec::with_capacity(26);
    for dx in -1isize..=1 {
        for dy in -1isize..=1 {
            for dz in -1isize..=1 {
                if dx == 0 && dy == 0 && dz == 0 {
                    continue;
                }
                let d = cell * ((dx * dx + dy * dy + dz * dz) as f64).sqrt();
                offs.push((dx, dy, dz, d));
            }
        }
    }
    let flat = |x: usize, y: usize, z: usize| (x * dims[1] + y) * dims[2] + z;
    let mut heap: BinaryHeap<Reverse<(OrderedFloat<f32>, u32)>> = BinaryHeap::new();
    for s in seeds {
        let ix = ((s[0] - origin[0]) / cell) as isize;
        let iy = ((s[1] - origin[1]) / cell) as isize;
        let iz = ((s[2] - origin[2]) / cell) as isize;
        if ix < 0 || iy < 0 || iz < 0 {
            continue;
        }
        let (ix, iy, iz) = (ix as usize, iy as usize, iz as usize);
        if ix >= dims[0] || iy >= dims[1] || iz >= dims[2] {
            continue;
        }
        let f = flat(ix, iy, iz);
        if gd[f] > 0.0 {
            gd[f] = 0.0;
            heap.push(Reverse((OrderedFloat(0.0f32), f as u32)));
        }
    }
    while let Some(Reverse((OrderedFloat(d), fu))) = heap.pop() {
        let fu = fu as usize;
        if d > gd[fu] {
            continue;
        }
        let z = fu % dims[2];
        let y = (fu / dims[2]) % dims[1];
        let x = fu / (dims[1] * dims[2]);
        for &(dx, dy, dz, dist) in &offs {
            let nx = x as isize + dx;
            let ny = y as isize + dy;
            let nz = z as isize + dz;
            if nx < 0 || ny < 0 || nz < 0 {
                continue;
            }
            let (nx, ny, nz) = (nx as usize, ny as usize, nz as usize);
            if nx >= dims[0] || ny >= dims[1] || nz >= dims[2] {
                continue;
            }
            let fv = flat(nx, ny, nz);
            // Entering a neutron-bearing cell moves at boosted speed; an empty
            // cell only at the unboosted range (regular chaining). This is the
            // density term.
            let speed = if counts[fv] > 0 { boost } else { jump_range };
            let nd = d + (dist / speed) as f32;
            if nd < gd[fv] {
                gd[fv] = nd;
                heap.push(Reverse((OrderedFloat(nd), fv as u32)));
            }
        }
    }
    HGrid { gd, dims, origin, cell }
}

/// Mmap-backed variant: the graph lives in .npy sidecars written by
/// feeders/build_sparse_neutron_graph.py and is mapped read-only, so every
/// worker on the box shares ONE page-cache copy (the array variant's in-RAM
/// copies were ~3.7 GB per process and exhausted the shared DB host). Mapped
/// once per process, keyed by the joined paths.
#[pyfunction]
#[pyo3(signature = (indptr_path, idx_path, dist_path, coords_path, srcs, dsts, jump_range, boost_mult, time_budget_s, allowed=None, scoop=None, tank_jumps=0, grid=None, gdims=None, gorigin=None, gcell=0.0))]
#[allow(clippy::too_many_arguments)]
fn csr_search_mmap<'py>(
    py: Python<'py>,
    indptr_path: String,
    idx_path: String,
    dist_path: String,
    coords_path: String,
    srcs: Vec<(usize, f64)>,
    dsts: Vec<(usize, f64)>,
    jump_range: f64,
    boost_mult: f64,
    time_budget_s: f64,
    allowed: Option<PyReadonlyArray1<'py, u8>>,
    scoop: Option<PyReadonlyArray1<'py, u8>>,
    tank_jumps: usize,
    grid: Option<PyReadonlyArray1<'py, u16>>,
    gdims: Option<Vec<usize>>,
    gorigin: Option<Vec<f64>>,
    gcell: f64,
) -> PyResult<(Option<Vec<usize>>, f64, u64)> {
    let allowed_o: Option<Vec<u8>> = match &allowed {
        Some(a) => Some(a.as_slice()?.to_vec()),
        None => None,
    };
    let scoop_o: Option<Vec<u8>> = match &scoop {
        Some(s) => Some(s.as_slice()?.to_vec()),
        None => None,
    };
    let grid_o: Option<Vec<u16>> = match &grid {
        Some(g) => Some(g.as_slice()?.to_vec()),
        None => None,
    };
    let key = format!("{indptr_path}|{idx_path}|{dist_path}|{coords_path}");
    let cache = MMAP_CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let store = {
        let mut guard = cache.lock().unwrap();
        match guard.get(&key) {
            Some(s) => s.clone(),
            None => {
                let open = || -> Result<MmapStore, String> {
                    Ok(MmapStore {
                        indptr: npy_open(&indptr_path, "<i8", 8)?,
                        idx: npy_open(&idx_path, "<i4", 4)?,
                        dist: npy_open(&dist_path, "<u2", 2)?,
                        coords: npy_open(&coords_path, "<f8", 8)?,
                    })
                };
                let s = std::sync::Arc::new(
                    open().map_err(pyo3::exceptions::PyValueError::new_err)?,
                );
                guard.insert(key, s.clone());
                s
            }
        }
    };
    Ok(py.detach(move || {
        let view = store.view();
        // Per-query density-grid Dijkstra from the destination cells; ~0.5 s
        // over ~2M cells, repaid many times over by the frontier collapse.
        let hg: Option<HGrid> = match (&grid_o, &gdims, &gorigin) {
            (Some(cnt), Some(dm), Some(og)) if dm.len() == 3 && og.len() == 3 && gcell > 0.0 => {
                let seeds: Vec<[f64; 3]> = dsts
                    .iter()
                    .map(|&(d, _)| view.coords[d])
                    .collect();
                Some(grid_jumps_to_go(
                    cnt,
                    [dm[0], dm[1], dm[2]],
                    [og[0], og[1], og[2]],
                    gcell,
                    &seeds,
                    jump_range,
                    boost_mult * jump_range,
                ))
            }
            _ => None,
        };
        match (&scoop_o, tank_jumps) {
            (Some(sc), t) if t >= 1 => csr_search_fuel_core(
                &view,
                &srcs,
                &dsts,
                jump_range,
                boost_mult,
                time_budget_s,
                allowed_o.as_deref(),
                sc,
                t,
                hg.as_ref(),
            ),
            _ => csr_search_core(
                &view,
                &srcs,
                &dsts,
                jump_range,
                boost_mult,
                time_budget_s,
                allowed_o.as_deref(),
                hg.as_ref(),
            ),
        }
    }))
}

/// Fuel-aware CSR search: state = (node, r), r = boosted jumps since refuel.
/// Mirrors search_core's B1 semantics (see csr_search docstring) over the
/// explicit sparse graph, so the backbone THREADS scoopable landings instead of
/// leaving the fuel layer to bolt on out-and-back diverts afterwards (the
/// Phase 1 fuel-naive backbone cost cutter Colonia->Sol 317 jumps vs the
/// corridor's 194 for exactly that reason).
#[allow(clippy::too_many_arguments)]
fn csr_search_fuel_core(
    g: &GraphView,
    srcs: &[(usize, f64)],
    dsts: &[(usize, f64)],
    jump_range: f64,
    boost_mult: f64,
    time_budget_s: f64,
    allowed: Option<&[u8]>,
    scoop: &[u8],
    tank_jumps: usize,
    hg: Option<&HGrid>,
) -> (Option<Vec<usize>>, f64, u64) {
    let n = g.indptr.len() - 1;
    let boost = boost_mult * jump_range;
    let t = tank_jumps;
    let slots = t + 1;
    let start = Instant::now();
    let mut best: Vec<f32> = vec![f32::INFINITY; n * slots];
    let mut par_node: Vec<i32> = vec![-1; n * slots];
    let mut par_r: Vec<i8> = vec![-1; n * slots];
    let h = |u: usize| -> f64 {
        let p = g.coords[u];
        let geom = dsts
            .iter()
            .map(|&(d, _)| {
                let q = g.coords[d];
                let dx = p[0] - q[0];
                let dy = p[1] - q[1];
                let dz = p[2] - q[2];
                OrderedFloat((dx * dx + dy * dy + dz * dz).sqrt() / boost)
            })
            .min()
            .map(|x| x.0)
            .unwrap_or(0.0);
        // Density-grid jumps-to-go, with slack for cell discretization (the
        // grid value may slightly overestimate; geometric stays the floor).
        match hg.and_then(|hgr| hgr.at(&p)) {
            Some(gj) => geom.max(gj as f64 * 0.95 - 1.0),
            None => geom,
        }
    };
    let sidx = |node: usize, r: usize| node * slots + r;
    let mut heap: BinaryHeap<Reverse<(OrderedFloat<f64>, u32, u8)>> = BinaryHeap::new();
    // Entry boards with a full tank (r = 0), like the corridor's entry edges.
    for &(s, c) in srcs {
        if (c as f32) < best[sidx(s, 0)] {
            best[sidx(s, 0)] = c as f32;
            heap.push(Reverse((OrderedFloat(c + h(s)), s as u32, 0)));
        }
    }
    let exit_of: std::collections::HashMap<usize, f64> = dsts.iter().cloned().collect();
    let mut best_goal = f64::INFINITY;
    let mut best_dst: i64 = -1;
    let mut best_dst_r: usize = 0;
    let mut pops: u64 = 0;
    while let Some(Reverse((OrderedFloat(f), u32u, r8))) = heap.pop() {
        let u = u32u as usize;
        let r = r8 as usize;
        pops += 1;
        if f >= best_goal {
            break;
        }
        if pops % 65536 == 0 && start.elapsed().as_secs_f64() > time_budget_s {
            return (None, -1.0, pops);
        }
        let gu = best[sidx(u, r)] as f64;
        if f - h(u) > gu + 1e-6 {
            continue; // stale
        }
        // Prefix-min on pop: a lower resource already reaches u at least as well.
        if r > 0 {
            let base = u * slots;
            let mut pm = f32::INFINITY;
            for rr in 0..r {
                if best[base + rr] < pm {
                    pm = best[base + rr];
                }
            }
            if pm as f64 <= gu {
                continue;
            }
        }
        if let Some(&ex) = exit_of.get(&u) {
            // Tail parity with the corridor: the boosted arrival is never
            // dry-penalized there, so not here either.
            let total = gu + ex;
            if total < best_goal {
                best_goal = total;
                best_dst = u as i64;
                best_dst_r = r;
            }
        }
        let (lo, hi) = (g.indptr[u] as usize, g.indptr[u + 1] as usize);
        for e in lo..hi {
            let v = g.idx[e] as usize;
            if let Some(mask) = allowed {
                if mask[v] == 0 {
                    continue;
                }
            }
            let d = g.dist_dly[e] as f64 / 10.0;
            let w = boosted_jumps(d, jump_range, boost);
            let (step, nr) = if w > 1 {
                // Chain edge: multi-jump regular crossing, resets like a gap edge.
                (w as f64, 0usize)
            } else if r >= t {
                // Dry boost: +2 divert folded in, land one boosted jump past full.
                (3.0, if scoop[v] != 0 { 0 } else { 1 })
            } else {
                (1.0, if scoop[v] != 0 { 0 } else { r + 1 })
            };
            let ng = gu + step;
            // Prefix-min dominance on relax.
            let base = v * slots;
            let mut pm = f32::INFINITY;
            for rr in 0..=nr {
                if best[base + rr] < pm {
                    pm = best[base + rr];
                }
            }
            if (ng as f32) < pm {
                best[sidx(v, nr)] = ng as f32;
                par_node[sidx(v, nr)] = u as i32;
                par_r[sidx(v, nr)] = r as i8;
                heap.push(Reverse((OrderedFloat(ng + h(v)), v as u32, nr as u8)));
            }
        }
    }
    if best_dst < 0 {
        return (None, -1.0, pops);
    }
    let mut seq = vec![best_dst as usize];
    let (mut cur, mut r) = (best_dst as usize, best_dst_r);
    while par_node[sidx(cur, r)] >= 0 {
        let pn = par_node[sidx(cur, r)] as usize;
        let pr = par_r[sidx(cur, r)] as usize;
        cur = pn;
        r = pr;
        seq.push(cur);
    }
    seq.reverse();
    (Some(seq), best_goal, pops)
}

#[allow(clippy::too_many_arguments)]
fn csr_search_core(
    g: &GraphView,
    srcs: &[(usize, f64)],
    dsts: &[(usize, f64)],
    jump_range: f64,
    boost_mult: f64,
    time_budget_s: f64,
    allowed: Option<&[u8]>,
    hg: Option<&HGrid>,
) -> (Option<Vec<usize>>, f64, u64) {
    let n = g.indptr.len() - 1;
    let boost = boost_mult * jump_range;
    let start = Instant::now();
    let mut best_g: Vec<f32> = vec![f32::INFINITY; n];
    let mut parent: Vec<i32> = vec![-1; n];
    // Heuristic: straight-line / boosted reach as the admissible floor, lifted
    // by the density-grid jumps-to-go when present (slacked for cell
    // discretization). Exit cost >= 0 is ignored (stays conservative).
    let h = |u: usize| -> f64 {
        let p = g.coords[u];
        let geom = dsts
            .iter()
            .map(|&(d, _)| {
                let q = g.coords[d];
                let dx = p[0] - q[0];
                let dy = p[1] - q[1];
                let dz = p[2] - q[2];
                OrderedFloat((dx * dx + dy * dy + dz * dz).sqrt() / boost)
            })
            .min()
            .map(|x| x.0)
            .unwrap_or(0.0);
        match hg.and_then(|hgr| hgr.at(&p)) {
            Some(gj) => geom.max(gj as f64 * 0.95 - 1.0),
            None => geom,
        }
    };
    let mut heap: BinaryHeap<Reverse<(OrderedFloat<f64>, u32)>> = BinaryHeap::new();
    for &(s, c) in srcs {
        if (c as f32) < best_g[s] {
            best_g[s] = c as f32;
            heap.push(Reverse((OrderedFloat(c + h(s)), s as u32)));
        }
    }
    let exit_of: std::collections::HashMap<usize, f64> = dsts.iter().cloned().collect();
    let mut best_goal = f64::INFINITY;
    let mut best_dst: i64 = -1;
    let mut pops: u64 = 0;
    while let Some(Reverse((OrderedFloat(f), u32u))) = heap.pop() {
        let u = u32u as usize;
        pops += 1;
        if f >= best_goal {
            break; // every remaining label is at least the settled goal
        }
        if pops % 65536 == 0 && start.elapsed().as_secs_f64() > time_budget_s {
            return (None, -1.0, pops);
        }
        let gu = best_g[u] as f64;
        if f - h(u) > gu + 1e-6 {
            continue; // stale heap entry
        }
        if let Some(&ex) = exit_of.get(&u) {
            let total = gu + ex;
            if total < best_goal {
                best_goal = total;
                best_dst = u as i64;
            }
        }
        let (lo, hi) = (g.indptr[u] as usize, g.indptr[u + 1] as usize);
        for e in lo..hi {
            let v = g.idx[e] as usize;
            if let Some(mask) = allowed {
                if mask[v] == 0 {
                    continue;
                }
            }
            let d = g.dist_dly[e] as f64 / 10.0;
            let w = boosted_jumps(d, jump_range, boost) as f64;
            let ng = gu + w;
            if (ng as f32) < best_g[v] {
                best_g[v] = ng as f32;
                parent[v] = u as i32;
                heap.push(Reverse((OrderedFloat(ng + h(v)), v as u32)));
            }
        }
    }
    if best_dst < 0 {
        return (None, -1.0, pops);
    }
    let mut seq = vec![best_dst as usize];
    let mut cur = best_dst as usize;
    while parent[cur] >= 0 {
        cur = parent[cur] as usize;
        seq.push(cur);
    }
    seq.reverse();
    (Some(seq), best_goal, pops)
}

/// Debug: kiddo's radius query (item ids + distances) for a point, to compare the
/// neighbour SET/order against scipy cKDTree and diagnose the native-vs-python gap.
#[pyfunction]
fn debug_within<'py>(
    cc: PyReadonlyArray2<'py, f64>,
    query: Vec<f64>,
    radius: f64,
) -> PyResult<Vec<(u64, f64)>> {
    let cc_o: Array2<f64> = cc.as_array().to_owned();
    let n = cc_o.shape()[0];
    let mut tree: KdTree<f64, 3> = KdTree::new();
    for i in 0..n {
        tree.add(&[cc_o[[i, 0]], cc_o[[i, 1]], cc_o[[i, 2]]], i as u64);
    }
    let q = [query[0], query[1], query[2]];
    Ok(tree
        .within_unsorted::<SquaredEuclidean>(&q, radius * radius)
        .into_iter()
        .map(|e| (e.item, e.distance.sqrt()))
        .collect())
}

/// Full-galaxy KD-tree cache: one tree + coords copy per process, keyed by the
/// coords array (data pointer + length). Building a 5M-point kiddo tree is ~3 s,
/// so it must happen ONCE, not per query. The coords are copied out so the GIL
/// can be released for the search.
struct OnDemandIndex {
    tree: KdTree<f64, 3>,
    coords: Vec<[f64; 3]>,
}

static TREE_CACHE: std::sync::OnceLock<
    std::sync::Mutex<Option<(usize, usize, std::sync::Arc<OnDemandIndex>)>>,
> = std::sync::OnceLock::new();

/// Shared full-galaxy KD-tree + coords, built once per coords array (keyed by data
/// pointer + length) and reused across `ondemand_search` / `backward_min_jumps` /
/// `boundary_mask` -- building the 5M-point tree is ~3 s, so it must not repeat.
fn get_ondemand_index(coords: &PyReadonlyArray2<'_, f64>) -> std::sync::Arc<OnDemandIndex> {
    let cc_arr = coords.as_array();
    let key = (cc_arr.as_ptr() as usize, cc_arr.shape()[0]);
    let cache = TREE_CACHE.get_or_init(|| std::sync::Mutex::new(None));
    let mut guard = cache.lock().unwrap();
    match guard.as_ref() {
        Some((p, l, idx)) if (*p, *l) == key => idx.clone(),
        _ => {
            let cc = coords.as_array();
            let n = cc.shape()[0];
            let mut co = Vec::with_capacity(n);
            let mut tree: KdTree<f64, 3> = KdTree::with_capacity(n);
            for i in 0..n {
                let p = [cc[[i, 0]], cc[[i, 1]], cc[[i, 2]]];
                tree.add(&p, i as u64);
                co.push(p);
            }
            let idx = std::sync::Arc::new(OnDemandIndex { tree, coords: co });
            *guard = Some((key.0, key.1, idx.clone()));
            idx
        }
    }
}

/// On-demand full-galaxy fuel-aware A*: NO materialised graph. Neighbours are
/// generated per expanded node by a KD-tree radius query at the boosted reach,
/// so the search has the FULL connectivity (the off-axis neutrons spansh uses,
/// which a pre-sparsified graph discarded). An ADAPTIVE per-node cap keeps only
/// the `neighbor_cap` best-toward-goal neighbours when a node has more than that
/// (the ultra-dense core, ~50k neighbours) -- so the cap bites ONLY where it
/// must and sparse/off-axis regions keep full connectivity. Fuel state (node, r)
/// mirrors the B1 model (scoopable landing resets r, a dry hop at r>=tank costs
/// 3 with the +2 divert folded in). Density heuristic optional.
#[pyfunction]
#[pyo3(signature = (coords, srcs, dsts, jump_range, boost_mult, time_budget_s, neighbor_cap, allowed=None, scoop=None, tank_jumps=0, grid=None, gdims=None, gorigin=None, gcell=0.0, hfield=None, gap_k=0, boundary=None, is_neutron=None, ffield=None, forbid_dry=false, reach_by_r=None))]
#[allow(clippy::too_many_arguments)]
fn ondemand_search<'py>(
    py: Python<'py>,
    coords: PyReadonlyArray2<'py, f64>,
    srcs: Vec<(usize, f64)>,
    dsts: Vec<(usize, f64)>,
    jump_range: f64,
    boost_mult: f64,
    time_budget_s: f64,
    neighbor_cap: usize,
    allowed: Option<PyReadonlyArray1<'py, u8>>,
    scoop: Option<PyReadonlyArray1<'py, u8>>,
    tank_jumps: usize,
    grid: Option<PyReadonlyArray1<'py, u16>>,
    gdims: Option<Vec<usize>>,
    gorigin: Option<Vec<f64>>,
    gcell: f64,
    // Precomputed per-node min-jumps-to-goal field (from `backward_min_jumps`),
    // used DIRECTLY as the A* heuristic (exact relaxed cost-to-go = ALT/landmark).
    // -1 marks a node unreachable to the goal in the relaxed graph (pruned). This
    // is the frontier-collapse lever: a near-exact h replaces the weak geometric
    // dist/boost estimate that let the on-demand frontier explode.
    hfield: Option<PyReadonlyArray1<'py, i32>>,
    // Void-crossing: gap edges at boundary nodes (0 = off, pure boost graph). Must
    // match the gap_k the hfield was built with so the heuristic stays exact.
    gap_k: usize,
    // Optional precomputed void-boundary mask (`boundary_mask`). When given, gap
    // edges require BOTH endpoints boundary (symmetric graph => exact field) and
    // the hot loop skips per-node centroid work. Must match the mask the hfield
    // was built with.
    boundary: Option<PyReadonlyArray1<'py, u8>>,
    // Per-node boost flag (1 = neutron/white-dwarf: reach = boost_mult*J; 0 = plain
    // bridge star: reach = J). When given, the graph is the mixed neutron+bridge-star
    // model that crosses the croix-noire voids with REAL symmetric regular edges, and
    // the synthetic gap machinery is bypassed. Must match the hfield's is_neutron.
    is_neutron: Option<PyReadonlyArray1<'py, u8>>,
    // Fuel-aware cost-to-go field (size n*(tank_jumps+1), from backward_fuel_field):
    // EXACT per-(node,r) heuristic -> optimal A* with no weight. Beats hfield.
    ffield: Option<PyReadonlyArray1<'py, i32>>,
    // Hard fuel constraint (lever B): forbid empty-tank dry jumps, every jump cost 1
    // = pure jump-minimization. Pair with an ffield/field built with the same flag.
    forbid_dry: bool,
    // EXPANDING REACH (fuel-dependent jump range): per fuel-resource plain reach,
    // reach_by_r[r] = jump range after r jumps burned since the last scoop (r=0 full
    // tank, heaviest/shortest; r->tank empty, lightest/longest). Neutron reach =
    // boost_mult * reach_by_r[r]. None = the old fixed scalar `jump_range` everywhere.
    // The hfield/geom floor MUST be built with the light-tank (max) reach to stay an
    // admissible lower bound once reach can expand. Reconstructed 2026-12-03: the
    // original on-demand threading was an uncommitted working-tree change lost to a
    // blanket git checkout; re-derived from the committed fuel-field pattern and
    // behaviorally verified (None path is byte-for-byte the old fixed-reach search).
    reach_by_r: Option<PyReadonlyArray1<'py, f64>>,
) -> PyResult<(Option<Vec<usize>>, f64, u64)> {
    let allowed_o: Option<Vec<u8>> = match &allowed {
        Some(a) => Some(a.as_slice()?.to_vec()),
        None => None,
    };
    let scoop_o: Option<Vec<u8>> = match &scoop {
        Some(s) => Some(s.as_slice()?.to_vec()),
        None => None,
    };
    let hfield_o: Option<Vec<i32>> = match &hfield {
        Some(h) => Some(h.as_slice()?.to_vec()),
        None => None,
    };
    let grid_o: Option<Vec<u16>> = match &grid {
        Some(g) => Some(g.as_slice()?.to_vec()),
        None => None,
    };
    let bound_o: Option<Vec<u8>> = match &boundary {
        Some(b) => Some(b.as_slice()?.to_vec()),
        None => None,
    };
    let neut_o: Option<Vec<u8>> = match &is_neutron {
        Some(nn) => Some(nn.as_slice()?.to_vec()),
        None => None,
    };
    let ffield_o: Option<Vec<i32>> = match &ffield {
        Some(ff) => Some(ff.as_slice()?.to_vec()),
        None => None,
    };
    let reach_by_r_o: Option<Vec<f64>> = match &reach_by_r {
        Some(rr) => Some(rr.as_slice()?.to_vec()),
        None => None,
    };
    let index = get_ondemand_index(&coords);
    Ok(py.detach(move || {
        let hg: Option<HGrid> = match (&grid_o, &gdims, &gorigin) {
            (Some(cnt), Some(dm), Some(og))
                if dm.len() == 3 && og.len() == 3 && gcell > 0.0 =>
            {
                let seeds: Vec<[f64; 3]> =
                    dsts.iter().map(|&(d, _)| index.coords[d]).collect();
                Some(grid_jumps_to_go(
                    cnt,
                    [dm[0], dm[1], dm[2]],
                    [og[0], og[1], og[2]],
                    gcell,
                    &seeds,
                    jump_range,
                    boost_mult * jump_range,
                ))
            }
            _ => None,
        };
        ondemand_core(
            &index,
            &srcs,
            &dsts,
            jump_range,
            boost_mult,
            time_budget_s,
            neighbor_cap,
            allowed_o.as_deref(),
            scoop_o.as_deref(),
            tank_jumps,
            hg.as_ref(),
            hfield_o.as_deref(),
            gap_k,
            bound_o.as_deref(),
            neut_o.as_deref(),
            ffield_o.as_deref(),
            forbid_dry,
            reach_by_r_o.as_deref(),
        )
    }))
}

#[allow(clippy::too_many_arguments)]
fn ondemand_core(
    idx: &OnDemandIndex,
    srcs: &[(usize, f64)],
    dsts: &[(usize, f64)],
    jump_range: f64,
    boost_mult: f64,
    time_budget_s: f64,
    neighbor_cap: usize,
    allowed: Option<&[u8]>,
    scoop: Option<&[u8]>,
    tank_jumps: usize,
    hg: Option<&HGrid>,
    hfield: Option<&[i32]>,
    gap_k: usize,
    boundary: Option<&[u8]>,
    is_neutron: Option<&[u8]>,
    // Fuel-aware heuristic field, size n*(tank+1), from `backward_fuel_field`. When
    // present it is the EXACT fuel cost-to-go per (node, r) -> A* stays optimal with
    // no weight. Takes precedence over hfield. slots must match (tank_jumps+1).
    ffield: Option<&[i32]>,
    // Hard fuel constraint (lever B): forbid empty-tank "dry" jumps, cost every jump
    // 1 -> pure jump-minimization with fuel feasibility. Pair with an ffield built
    // with the same flag so the heuristic stays exact. Default false = soft (dry=3).
    forbid_dry: bool,
    // Expanding reach (see ondemand_search). None = fixed scalar jump_range. Length
    // = tank fuel states; indexed by r (clamped to the last slot).
    reach_by_r: Option<&[f64]>,
) -> (Option<Vec<usize>>, f64, u64) {
    let coords = &idx.coords;
    let tree = &idx.tree;
    let n = coords.len();
    let boost = boost_mult * jump_range;
    // Plain (unboosted) jump range at fuel state r: reach_by_r[r] grows as fuel
    // burns; None keeps the fixed jump_range -> this path is identical to the old
    // fixed-reach search. r clamped so an over-tank index yields the lightest reach.
    let reach_plain = |ri: usize| -> f64 {
        match reach_by_r {
            Some(rb) if !rb.is_empty() => rb[ri.min(rb.len() - 1)],
            _ => jump_range,
        }
    };
    // Fuel state only when a tank + scoop array is given; else plain min-jumps.
    let fuel = scoop.is_some() && tank_jumps >= 1;
    let t = if fuel { tank_jumps } else { 0 };
    let slots = t + 1;
    let start = Instant::now();
    let mut best: Vec<f32> = vec![f32::INFINITY; n * slots];
    let mut par_node: Vec<i32> = vec![-1; n * slots];
    let mut par_r: Vec<i8> = vec![-1; n * slots];
    let sidx = |node: usize, r: usize| node * slots + r;
    // Distance (ly) from a point to the nearest exit candidate.
    let ddist = |p: &[f64; 3]| -> f64 {
        dsts.iter()
            .map(|&(d, _)| {
                let q = coords[d];
                OrderedFloat(
                    ((p[0] - q[0]).powi(2) + (p[1] - q[1]).powi(2) + (p[2] - q[2]).powi(2))
                        .sqrt(),
                )
            })
            .min()
            .map(|x| x.0)
            .unwrap_or(0.0)
    };
    let h = |u: usize, r: usize| -> f64 {
        let geom = ddist(&coords[u]) / boost;
        // Fuel-aware field (ffield) wins: EXACT fuel cost-to-go from the (node, r)
        // state, so A* needs NO weight and stays optimal. Indexed by the live fuel
        // state r. Else the no-fuel min-jumps field (hfield, per node), else geom.
        // -1 = unreachable => +inf (prune). Max with geom so a partial field can
        // never under-cut the geometric floor.
        if let Some(ff) = ffield {
            let hj = ff[u * slots + r];
            if hj < 0 {
                return f64::INFINITY;
            }
            return (hj as f64).max(geom);
        }
        if let Some(hf) = hfield {
            let hj = hf[u];
            if hj < 0 {
                return f64::INFINITY;
            }
            return (hj as f64).max(geom);
        }
        match hg.and_then(|g| g.at(&coords[u])) {
            Some(gj) => geom.max(gj as f64 * 0.95 - 1.0),
            None => geom,
        }
    };
    let exit_of: std::collections::HashMap<usize, f64> = dsts.iter().cloned().collect();
    // Heap key = (f, -g, node, r). With an EXACT heuristic (ffield) every expanded
    // state has f == C*, so A* would otherwise flood the whole fuel-state degeneracy
    // plateau (many (node,r) tie at the optimum). The -g tie-break pops the DEEPEST
    // (largest g => smallest h => closest-to-goal) equal-f state first, so the search
    // DIVES to the goal along the plateau instead of fanning across it; the first goal
    // pop then sets best_goal == C* and the next pop (f >= best_goal) breaks. Pure
    // efficiency: tie order never affects the optimal cost.
    let mut heap: BinaryHeap<Reverse<(OrderedFloat<f64>, OrderedFloat<f64>, u32, u8)>> =
        BinaryHeap::new();
    for &(s, c) in srcs {
        if (c as f32) < best[sidx(s, 0)] {
            best[sidx(s, 0)] = c as f32;
            heap.push(Reverse((OrderedFloat(c + h(s, 0)), OrderedFloat(-c), s as u32, 0)));
        }
    }
    let mut best_goal = f64::INFINITY;
    let mut best_dst: i64 = -1;
    let mut best_dst_r: usize = 0;
    let mut pops: u64 = 0;
    // Scratch reused across expansions to avoid per-node allocation.
    let mut cand: Vec<(f64, usize)> = Vec::new();
    while let Some(Reverse((OrderedFloat(f), _, u32u, r8))) = heap.pop() {
        let u = u32u as usize;
        let r = r8 as usize;
        pops += 1;
        if f >= best_goal {
            break;
        }
        if pops % 16384 == 0 && start.elapsed().as_secs_f64() > time_budget_s {
            return (None, -1.0, pops);
        }
        let gu = best[sidx(u, r)] as f64;
        if f - h(u, r) > gu + 1e-6 {
            continue;
        }
        if r > 0 {
            let base = u * slots;
            let mut pm = f32::INFINITY;
            for rr in 0..r {
                if best[base + rr] < pm {
                    pm = best[base + rr];
                }
            }
            if pm as f64 <= gu {
                continue;
            }
        }
        if let Some(&ex) = exit_of.get(&u) {
            let total = gu + ex;
            if total < best_goal {
                best_goal = total;
                best_dst = u as i64;
                best_dst_r = r;
            }
        }
        // On-demand neighbours within reach. In the mixed bridge-star model
        // (is_neutron given), reach = boost only FROM a neutron, else the plain
        // jump range J -- real regular edges cross the voids. Else uniform boost.
        // Accumulate the neighbour centroid (over ALL neighbours, before the cap)
        // for the void-boundary gate -- identical to the field's gate.
        let pu = coords[u];
        let reach_u = match is_neutron {
            Some(nn) if nn[u] == 0 => reach_plain(r),
            _ => boost_mult * reach_plain(r),
        };
        cand.clear();
        let mut deg = 0usize;
        let (mut cx, mut cy, mut cz) = (0.0f64, 0.0f64, 0.0f64);
        for e in tree.within_unsorted::<SquaredEuclidean>(&pu, reach_u * reach_u) {
            let v = e.item as usize;
            if v == u {
                continue;
            }
            if let Some(mask) = allowed {
                if mask[v] == 0 {
                    continue;
                }
            }
            let pv = coords[v];
            deg += 1;
            cx += pv[0] - pu[0];
            cy += pv[1] - pu[1];
            cz += pv[2] - pu[2];
            cand.push((ddist(&pv), v)); // key = progress-to-goal
        }
        // Adaptive cap: only the core blows past `neighbor_cap`. Keep the
        // cap-best toward the goal (smallest dist-to-destination).
        if neighbor_cap > 0 && cand.len() > neighbor_cap {
            cand.select_nth_unstable_by(neighbor_cap, |a, b| a.0.partial_cmp(&b.0).unwrap());
            cand.truncate(neighbor_cap);
        }
        for &(_, v) in &cand {
            let (step, nr) = if fuel {
                let sc = scoop.map(|s| s[v] != 0).unwrap_or(false);
                if r >= t {
                    // Tank empty. Soft model: a "dry" jump at cost 3. HARD model
                    // (forbid_dry, lever B): a jump with no fuel is physically
                    // impossible -> emit NO edge, so the only way on is to have
                    // reached a scoopable node first. Makes the objective pure
                    // jump-count (every emitted jump costs 1) with fuel as a hard
                    // feasibility constraint, matching spansh.
                    if forbid_dry {
                        continue;
                    }
                    (3.0, if sc { 0 } else { 1 })
                } else {
                    (1.0, if sc { 0 } else { r + 1 })
                }
            } else {
                (1.0, 0)
            };
            let ng = gu + step;
            let base = v * slots;
            let mut pm = f32::INFINITY;
            for rr in 0..=nr {
                if best[base + rr] < pm {
                    pm = best[base + rr];
                }
            }
            if (ng as f32) < pm {
                best[sidx(v, nr)] = ng as f32;
                par_node[sidx(v, nr)] = u as i32;
                par_r[sidx(v, nr)] = r as i8;
                heap.push(Reverse((OrderedFloat(ng + h(v, nr)), OrderedFloat(-ng), v as u32, nr as u8)));
            }
        }
        // Void-crossing: at a boundary node (sparse/one-sided neighbourhood) add
        // gap bridges across the croix-noire slabs, cost `boosted_jumps`. In fuel
        // mode a bridge is `c` regular jumps draining the tank (scoopable target
        // refuels); no-fuel treats it as a plain cost-`c` edge.
        if gap_k > 0 && is_neutron.is_none() {
            // Boundary gate: the precomputed mask (symmetric gap graph) when given,
            // else the on-the-fly anisotropy/degree test from this node's neighbours.
            let at_boundary = match boundary {
                Some(b) => b[u] != 0,
                None => {
                    let off = if deg > 0 {
                        ((cx / deg as f64).powi(2)
                            + (cy / deg as f64).powi(2)
                            + (cz / deg as f64).powi(2))
                        .sqrt()
                    } else {
                        f64::INFINITY
                    };
                    is_void_boundary(deg, off, boost)
                }
            };
            if at_boundary {
                for (v, c) in
                    gap_neighbours(tree, u, boost, jump_range, gap_k, allowed, &pu, deg, boundary)
                {
                    let (step, nr) = if fuel {
                        let sc = scoop.map(|s| s[v] != 0).unwrap_or(false);
                        (c as f64, if sc { 0 } else { (r + c as usize).min(t) })
                    } else {
                        (c as f64, 0)
                    };
                    let ng = gu + step;
                    let base = v * slots;
                    let mut pm = f32::INFINITY;
                    for rr in 0..=nr {
                        if best[base + rr] < pm {
                            pm = best[base + rr];
                        }
                    }
                    if (ng as f32) < pm {
                        best[sidx(v, nr)] = ng as f32;
                        par_node[sidx(v, nr)] = u as i32;
                        par_r[sidx(v, nr)] = r as i8;
                        heap.push(Reverse((OrderedFloat(ng + h(v, nr)), OrderedFloat(-ng), v as u32, nr as u8)));
                    }
                }
            }
        }
    }
    if best_dst < 0 {
        return (None, -1.0, pops);
    }
    let mut seq = vec![best_dst as usize];
    let (mut curn, mut curr) = (best_dst as usize, best_dst_r);
    while par_node[sidx(curn, curr)] >= 0 {
        let pn = par_node[sidx(curn, curr)] as usize;
        let pr = par_r[sidx(curn, curr)] as usize;
        curn = pn;
        curr = pr;
        seq.push(curn);
    }
    seq.reverse();
    (Some(seq), best_goal, pops)
}

// Void-crossing (gap-edge) tuning. A node is a "void boundary" -- it needs gap
// edges to bridge a neutron desert -- when it has few boost neighbours (sparse)
// OR they are lopsided to one side (the other side is void). Direction-free so
// the field and the forward search share an IDENTICAL graph.
const GAP_ANISO_FRAC: f64 = 0.15;
const GAP_MIN_DEG: usize = 12;

#[inline]
fn is_void_boundary(deg: usize, centroid_off: f64, boost: f64) -> bool {
    deg < GAP_MIN_DEG || centroid_off > boost * GAP_ANISO_FRAC
}

/// Gap (void-crossing) edges from node `u`: the nearest `gap_k` neutrons BEYOND
/// boost reach but within the max bridge (32 J), each priced as a boosted
/// multi-jump bridge (`boosted_jumps`: boost off the current neutron, then regular
/// jumps across the desert). Uses a BOUNDED k-NN (nearest_n), not a 32 J radius
/// query -- a radius query returns thousands of in-reach neutrons and cost 661s
/// over 5M nodes; the nearest few beyond-boost is all a bridge needs. `deg` (the
/// node's boost-neighbour count) sizes the probe so a one-sided high-degree
/// boundary node still sees past its own side. Mirrors the corridor gap model
/// minus its goal-directional filter, so the backward field and the forward search
/// generate the SAME edges (=> the field stays an exact cost-to-go for the search).
#[allow(clippy::too_many_arguments)]
fn gap_neighbours(
    tree: &KdTree<f64, 3>,
    u: usize,
    boost: f64,
    j: f64,
    gap_k: usize,
    allowed: Option<&[u8]>,
    pu: &[f64; 3],
    deg: usize,
    boundary: Option<&[u8]>,
) -> Vec<(usize, i64)> {
    // Probe past the within-boost ring (deg of them, nearest) plus a margin for
    // masked-out / the gap_k we keep. nearest_n returns ascending by distance.
    let max_bridge = GAP_RADII_J[GAP_RADII_J.len() - 1] * j;
    let qty = (deg + gap_k + 32).max(64);
    let mut out: Vec<(usize, i64)> = Vec::with_capacity(gap_k);
    for e in tree.nearest_n::<SquaredEuclidean>(pu, qty) {
        let v = e.item as usize;
        if v == u {
            continue;
        }
        let d = e.distance.sqrt();
        if d <= boost + 1e-6 {
            continue; // already reachable as a boost neighbour, not a gap target
        }
        if d > max_bridge {
            break; // nearest_n is sorted; nothing closer remains
        }
        if let Some(m) = allowed {
            if m[v] == 0 {
                continue;
            }
        }
        // SYMMETRIC gate: when a boundary mask is given, keep only boundary targets.
        // A gap edge then exists iff BOTH endpoints are boundary -> the gap graph is
        // undirected -> the backward field is the exact cost-to-go the forward search
        // pays (no x->Sol vs Sol->x skew that inflates the frontier).
        if let Some(b) = boundary {
            if b[v] == 0 {
                continue;
            }
        }
        out.push((v, boosted_jumps(d, j, boost)));
        if out.len() >= gap_k {
            break;
        }
    }
    out
}

/// Per-node void-boundary mask (1 = boundary) over the full boost graph: one pass,
/// each node's within-boost neighbourhood -> [`is_void_boundary`]. Ship/destination
/// agnostic + cacheable (one 5M-byte array). Feeding it to `backward_min_jumps` and
/// `ondemand_search` makes gap edges SYMMETRIC (both endpoints must be boundary) and
/// skips the per-expansion centroid work in the hot loop.
#[pyfunction]
#[pyo3(signature = (coords, jump_range, boost_mult, allowed=None))]
fn boundary_mask<'py>(
    py: Python<'py>,
    coords: PyReadonlyArray2<'py, f64>,
    jump_range: f64,
    boost_mult: f64,
    allowed: Option<PyReadonlyArray1<'py, u8>>,
) -> PyResult<Vec<u8>> {
    let allowed_o: Option<Vec<u8>> = match &allowed {
        Some(a) => Some(a.as_slice()?.to_vec()),
        None => None,
    };
    let index = get_ondemand_index(&coords);
    Ok(py.detach(move || {
        let coords = &index.coords;
        let tree = &index.tree;
        let n = coords.len();
        let boost = boost_mult * jump_range;
        let r2 = boost * boost;
        let am = allowed_o.as_deref();
        let mut mask = vec![0u8; n];
        for u in 0..n {
            if let Some(m) = am {
                if m[u] == 0 {
                    continue;
                }
            }
            let pu = coords[u];
            let mut deg = 0usize;
            let (mut cx, mut cy, mut cz) = (0.0f64, 0.0f64, 0.0f64);
            for e in tree.within_unsorted::<SquaredEuclidean>(&pu, r2) {
                let v = e.item as usize;
                if v == u {
                    continue;
                }
                if let Some(m) = am {
                    if m[v] == 0 {
                        continue;
                    }
                }
                let pv = coords[v];
                deg += 1;
                cx += pv[0] - pu[0];
                cy += pv[1] - pu[1];
                cz += pv[2] - pu[2];
            }
            let off = if deg > 0 {
                ((cx / deg as f64).powi(2)
                    + (cy / deg as f64).powi(2)
                    + (cz / deg as f64).powi(2))
                .sqrt()
            } else {
                f64::INFINITY
            };
            if is_void_boundary(deg, off, boost) {
                mask[u] = 1;
            }
        }
        mask
    }))
}

/// Backward min-jumps field: one BFS from the goal node(s) over the boost-reach
/// graph, returning a per-node i32 field = exact minimum boost-jumps from each
/// node to the goal in the fuel-RELAXED graph (every within-reach hop costs 1).
/// -1 marks a node the goal cannot reach. The boost-reach graph is undirected
/// (within(u,boost) <=> within(v,boost)), so a single backward BFS gives the
/// exact cost-to-go for EVERY node -- this is the cacheable ALT/landmark
/// heuristic the RF-A* plan feeds into `ondemand_search` (hfield) to collapse
/// the forward frontier. Ship-agnostic (min-jumps only); `allowed` optionally
/// restricts to usable nodes (companion/permit mask) to match the forward search.
/// `gap_k > 0` adds void-crossing gap edges at boundary nodes (cost > 1) so the
/// field spans the croix-noire slabs that fragment the pure-boost graph; it is
/// then a Dijkstra, not a BFS. `gap_k = 0` = the pure boost-BFS (back-compatible).
/// Offline cost: one full-graph sweep (each node settled once); minutes on 5M
/// nodes, run with nice. The KD-tree is the shared process cache (built once).
#[pyfunction]
#[pyo3(signature = (coords, goals, jump_range, boost_mult, allowed=None, gap_k=0, boundary=None, is_neutron=None))]
fn backward_min_jumps<'py>(
    py: Python<'py>,
    coords: PyReadonlyArray2<'py, f64>,
    goals: Vec<usize>,
    jump_range: f64,
    boost_mult: f64,
    allowed: Option<PyReadonlyArray1<'py, u8>>,
    gap_k: usize,
    boundary: Option<PyReadonlyArray1<'py, u8>>,
    // Mixed bridge-star model (see `ondemand_search`): when given, the field is the
    // EXACT backward min-jumps over the real neutron+bridge-star graph. In-edges are
    // REVERSED to respect the physical boost-direction asymmetry (a neutron reaches a
    // bridge star one-way): predecessors of w = {within J of w} U {neutrons within
    // boost of w}. All cost 1, so gap edges are bypassed.
    is_neutron: Option<PyReadonlyArray1<'py, u8>>,
) -> PyResult<Vec<i32>> {
    let allowed_o: Option<Vec<u8>> = match &allowed {
        Some(a) => Some(a.as_slice()?.to_vec()),
        None => None,
    };
    let bound_o: Option<Vec<u8>> = match &boundary {
        Some(b) => Some(b.as_slice()?.to_vec()),
        None => None,
    };
    let neut_o: Option<Vec<u8>> = match &is_neutron {
        Some(nn) => Some(nn.as_slice()?.to_vec()),
        None => None,
    };
    let index = get_ondemand_index(&coords);
    Ok(py.detach(move || {
        let coords = &index.coords;
        let tree = &index.tree;
        let n = coords.len();
        let boost = boost_mult * jump_range;
        let r2 = boost * boost;
        let am = allowed_o.as_deref();
        let bm = bound_o.as_deref();
        let nm = neut_o.as_deref();
        let jr = jump_range;
        let mut dist: Vec<i32> = vec![-1; n];
        // Fast path (gap_k == 0): all edges cost 1, so the min-jumps field is a plain
        // BFS. Run it level-synchronised, with each frontier node's KD range query (the
        // 96%-of-time hotspot: profiled 107s build == N range queries) executed in
        // PARALLEL via rayon. Unit edges => the first level that reaches v is its min
        // distance, identical to the Dijkstra below (parity-tested). gap_k > 0 keeps the
        // exact weighted Dijkstra (void-boundary gap edges), untouched.
        if gap_k == 0 {
            use rayon::prelude::*;
            let mut frontier: Vec<u32> = Vec::new();
            for &g in &goals {
                if g < n && dist[g] < 0 {
                    if let Some(mask) = am {
                        if mask[g] == 0 {
                            continue;
                        }
                    }
                    dist[g] = 0;
                    frontier.push(g as u32);
                }
            }
            let mut d = 0i32;
            while !frontier.is_empty() {
                d += 1;
                // Parallel: predecessors of every frontier node. Reversed in-edge filter
                // (same as the serial path): v -> u is valid iff |u-v| <= J, else only if
                // v is a neutron (reach == boost). Duplicates across frontier nodes are
                // fine -- the serial dedup below keeps the first (== min) reach.
                let cands: Vec<u32> = frontier
                    .par_iter()
                    .flat_map_iter(|&uu| {
                        let u = uu as usize;
                        let pu = coords[u];
                        tree.within_unsorted::<SquaredEuclidean>(&pu, r2)
                            .into_iter()
                            .filter_map(move |e| {
                                let v = e.item as usize;
                                if v == u {
                                    return None;
                                }
                                if let Some(mask) = am {
                                    if mask[v] == 0 {
                                        return None;
                                    }
                                }
                                if let Some(nn) = nm {
                                    if e.distance.sqrt() > jr + 1e-6 && nn[v] == 0 {
                                        return None;
                                    }
                                }
                                Some(e.item as u32)
                            })
                            .collect::<Vec<u32>>()
                    })
                    .collect();
                let mut next: Vec<u32> = Vec::with_capacity(cands.len());
                for vv in cands {
                    let v = vv as usize;
                    if dist[v] < 0 {
                        dist[v] = d;
                        next.push(vv);
                    }
                }
                frontier = next;
            }
            return dist;
        }
        // Dijkstra: boost edges cost 1, gap edges cost `boosted_jumps` (>1). With
        // gap_k=0 all edges cost 1, so this degenerates to the boost-BFS.
        let mut heap: BinaryHeap<Reverse<(i32, u32)>> = BinaryHeap::new();
        for &g in &goals {
            if g < n && dist[g] < 0 {
                if let Some(mask) = am {
                    if mask[g] == 0 {
                        continue;
                    }
                }
                dist[g] = 0;
                heap.push(Reverse((0, g as u32)));
            }
        }
        while let Some(Reverse((d, u32u))) = heap.pop() {
            let u = u32u as usize;
            if d > dist[u] {
                continue; // stale heap entry
            }
            let pu = coords[u];
            // Boost neighbours (cost 1); accumulate the neighbour centroid for the
            // void-boundary gate in the same pass.
            let mut deg = 0usize;
            let (mut cx, mut cy, mut cz) = (0.0f64, 0.0f64, 0.0f64);
            for e in tree.within_unsorted::<SquaredEuclidean>(&pu, r2) {
                let v = e.item as usize;
                if v == u {
                    continue;
                }
                if let Some(mask) = am {
                    if mask[v] == 0 {
                        continue;
                    }
                }
                // Mixed bridge-star model: REVERSED in-edge filter. A predecessor v
                // reaches u (v->u forward) iff u is within v's reach: always if
                // |u-v|<=J (reach>=J for any star), else only if v is a neutron
                // (reach=boost). All cost 1.
                if let Some(nn) = nm {
                    if e.distance.sqrt() > jr + 1e-6 && nn[v] == 0 {
                        continue;
                    }
                }
                let pv = coords[v];
                deg += 1;
                cx += pv[0] - pu[0];
                cy += pv[1] - pu[1];
                cz += pv[2] - pu[2];
                let nd = d + 1;
                if dist[v] < 0 || nd < dist[v] {
                    dist[v] = nd;
                    heap.push(Reverse((nd, v as u32)));
                }
            }
            if gap_k > 0 && nm.is_none() {
                let at_boundary = match bm {
                    Some(b) => b[u] != 0,
                    None => {
                        let off = if deg > 0 {
                            ((cx / deg as f64).powi(2)
                                + (cy / deg as f64).powi(2)
                                + (cz / deg as f64).powi(2))
                            .sqrt()
                        } else {
                            f64::INFINITY
                        };
                        is_void_boundary(deg, off, boost)
                    }
                };
                if at_boundary {
                    for (v, c) in gap_neighbours(tree, u, boost, jump_range, gap_k, am, &pu, deg, bm)
                    {
                        let nd = d + c as i32;
                        if dist[v] < 0 || nd < dist[v] {
                            dist[v] = nd;
                            heap.push(Reverse((nd, v as u32)));
                        }
                    }
                }
            }
        }
        dist
    }))
}

/// Backward FUEL cost-to-go field over (node, r) states (r = jumps since the last
/// scoop, 0..tank). Returns an i32 array of size n*(tank+1), indexed [node*(tank+1)+r]
/// = min fuel-cost from being at `node` with fuel-state `r` to the goal, EXACT under
/// the same fuel model `ondemand_search` flies (dry hop at r==tank costs 3 incl. the
/// +2 divert; a scoopable landing resets r to 0). Feeding this to `ondemand_search`
/// (ffield) makes the forward A* optimal with NO weight, collapsing the frontier that
/// the no-fuel field left fat once diverts enter. It is a backward Dijkstra that
/// INVERTS the forward transition: when a state (v, rv) is settled, its predecessors
/// (u, r) are the states that jump INTO it -- scoopable v only has rv==0 preds (all r,
/// cost 1 or 3-if-dry); non-scoopable v has rv>=1 preds from (u, rv-1) cost 1, plus
/// rv==1 also from the dry (u, tank) cost 3. Spatial preds use the reversed reach
/// query (within J of v, or neutrons within boost of v). -1 = unreachable. Ship-
/// parameterized by tank_jumps + scoop + J; ~(tank+1)x the no-fuel build, cacheable.
#[pyfunction]
#[pyo3(signature = (coords, goals, jump_range, boost_mult, scoop, tank_jumps, is_neutron=None, allowed=None, forbid_dry=false))]
#[allow(clippy::too_many_arguments)]
fn backward_fuel_field<'py>(
    py: Python<'py>,
    coords: PyReadonlyArray2<'py, f64>,
    goals: Vec<usize>,
    jump_range: f64,
    boost_mult: f64,
    scoop: PyReadonlyArray1<'py, u8>,
    tank_jumps: usize,
    is_neutron: Option<PyReadonlyArray1<'py, u8>>,
    allowed: Option<PyReadonlyArray1<'py, u8>>,
    // Hard fuel constraint (lever B): forbid dry hops so the field is the EXACT
    // min-JUMPS cost-to-go (every jump 1, fuel a hard feasibility constraint).
    forbid_dry: bool,
) -> PyResult<Vec<i32>> {
    let scoop_o: Vec<u8> = scoop.as_slice()?.to_vec();
    let neut_o: Option<Vec<u8>> = match &is_neutron {
        Some(nn) => Some(nn.as_slice()?.to_vec()),
        None => None,
    };
    let allowed_o: Option<Vec<u8>> = match &allowed {
        Some(a) => Some(a.as_slice()?.to_vec()),
        None => None,
    };
    let index = get_ondemand_index(&coords);
    Ok(py.detach(move || {
        let coords = &index.coords;
        let tree = &index.tree;
        let n = coords.len();
        let boost = boost_mult * jump_range;
        let r2 = boost * boost;
        let jr = jump_range;
        let t = tank_jumps.max(1);
        let slots = t + 1;
        let sc = &scoop_o;
        let nm = neut_o.as_deref();
        let am = allowed_o.as_deref();
        let sidx = |node: usize, r: usize| node * slots + r;
        let mut dist: Vec<i32> = vec![-1; n * slots];
        let mut heap: BinaryHeap<Reverse<(i32, u32, u8)>> = BinaryHeap::new();
        // Goal: arriving at a goal node ends the route at ANY fuel state -> cost 0.
        for &g in &goals {
            if g >= n {
                continue;
            }
            if let Some(m) = am {
                if m[g] == 0 {
                    continue;
                }
            }
            for r in 0..=t {
                if dist[sidx(g, r)] < 0 {
                    dist[sidx(g, r)] = 0;
                    heap.push(Reverse((0, g as u32, r as u8)));
                }
            }
        }
        while let Some(Reverse((dv, vu, rvu))) = heap.pop() {
            let v = vu as usize;
            let rv = rvu as usize;
            if dv > dist[sidx(v, rv)] {
                continue; // stale
            }
            let v_scoop = sc[v] != 0;
            // Which predecessors exist is decided by (v_scoop, rv); skip the spatial
            // query entirely for states with no predecessors.
            if v_scoop && rv != 0 {
                continue; // scoopable nodes are only ever ARRIVED-AT with r=0
            }
            if !v_scoop && rv == 0 {
                continue; // a non-scoopable node never resets r to 0
            }
            let pv = coords[v];
            for e in tree.within_unsorted::<SquaredEuclidean>(&pv, r2) {
                let u = e.item as usize;
                if u == v {
                    continue;
                }
                if let Some(m) = am {
                    if m[u] == 0 {
                        continue;
                    }
                }
                // Reversed reach: u jumps to v iff v is within u's reach (any star
                // within J, or a neutron within boost).
                if e.distance.sqrt() > jr + 1e-6 && nm.map_or(false, |m| m[u] == 0) {
                    continue;
                }
                let mut relax = |r: usize, step: i32| {
                    let nd = dv + step;
                    let idx = sidx(u, r);
                    if dist[idx] < 0 || nd < dist[idx] {
                        dist[idx] = nd;
                        heap.push(Reverse((nd, u as u32, r as u8)));
                    }
                };
                if v_scoop {
                    // rv == 0: reachable from ANY fuel state r (cost 1, or 3 if dry).
                    // HARD model (forbid_dry): drop the r == t dry predecessor entirely.
                    let rmax = if forbid_dry { t } else { t + 1 }; // 0..t  vs  0..=t
                    for r in 0..rmax {
                        relax(r, if r < t { 1 } else { 3 });
                    }
                } else {
                    // rv in 1..=t: from (u, rv-1) with a normal cost-1 jump.
                    relax(rv - 1, 1);
                    // rv == 1 is ALSO the dry landing from a full tank (u, t), cost 3 --
                    // only in the soft model; the hard model forbids it.
                    if rv == 1 && !forbid_dry {
                        relax(t, 3);
                    }
                }
            }
        }
        dist
    }))
}


// --- CCH feasibility probe: contract a region, measure shortcut blow-up. ---
use std::collections::HashMap;

fn cch_witness(
    adj: &[HashMap<usize, u32>],
    u: usize,
    w: usize,
    banned: usize,
    maxcost: u32,
    limit: usize,
) -> bool {
    let mut dist: HashMap<usize, u32> = HashMap::new();
    dist.insert(u, 0);
    let mut heap: BinaryHeap<Reverse<(u32, usize)>> = BinaryHeap::new();
    heap.push(Reverse((0, u)));
    let mut settled = 0usize;
    while let Some(Reverse((d, x))) = heap.pop() {
        if d > *dist.get(&x).unwrap_or(&u32::MAX) {
            continue;
        }
        if x == w {
            return d <= maxcost;
        }
        if d >= maxcost {
            break;
        }
        settled += 1;
        if settled > limit {
            return false; // give up -> treat as no witness (over-counts shortcuts)
        }
        for (&y, &wt) in &adj[x] {
            if y == banned {
                continue;
            }
            let nd = d + wt;
            if nd < *dist.get(&y).unwrap_or(&u32::MAX) {
                dist.insert(y, nd);
                heap.push(Reverse((nd, y)));
            }
        }
    }
    false
}

fn cch_edge_diff(adj: &[HashMap<usize, u32>], v: usize, limit: usize) -> i64 {
    let nb: Vec<(usize, u32)> = adj[v].iter().map(|(&k, &w)| (k, w)).collect();
    let mut sc = 0i64;
    for i in 0..nb.len() {
        for j in (i + 1)..nb.len() {
            let need = nb[i].1 + nb[j].1;
            if !cch_witness(adj, nb[i].0, nb[j].0, v, need, limit) {
                sc += 1;
            }
        }
    }
    sc - nb.len() as i64
}

/// Contract an n-node region (unit-weight edges) with edge-difference lazy
/// ordering + bounded-Dijkstra witness search. Full-debug telemetry: returns
/// (shortcuts, max_degree_ever, contracted, pq_init_ms, trend) where each trend
/// row is (order, cum_shortcuts, window_shortcuts, edges_remaining,
/// max_deg_remaining, mean_deg_remaining_x100, max_shortcut_weight) -- so the
/// caller can watch the shortcut RATE and the remaining-graph degree and see
/// exactly where any explosion happens. Witness limit over-counts shortcuts
/// when it gives up (conservative). report_every rows the trend.
#[pyfunction]
#[allow(clippy::type_complexity)]
fn cch_contract(
    py: Python<'_>,
    n: usize,
    edges: Vec<(u32, u32)>,
    witness_limit: usize,
    timecap_s: f64,
    report_every: usize,
) -> PyResult<(u64, usize, usize, u64, Vec<(usize, u64, u64, u64, usize, u64, u32)>)> {
    Ok(py.detach(move || {
        let mut adj: Vec<HashMap<usize, u32>> = vec![HashMap::new(); n];
        for (a, b) in &edges {
            adj[*a as usize].insert(*b as usize, 1);
            adj[*b as usize].insert(*a as usize, 1);
        }
        let mut edges_remaining: u64 = edges.len() as u64;
        let mut live_nodes: usize = adj.iter().filter(|a| !a.is_empty()).count();
        let t_init = Instant::now();
        // Lazy init: seed with cheap DEGREE; the pop-time edge-difference
        // recompute (below) corrects the order. Avoids an O(n*deg^2) upfront
        // pass that dominated on the dense region.
        let mut pq: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::new();
        for v in 0..n {
            if !adj[v].is_empty() {
                pq.push(Reverse((adj[v].len() as i64, v)));
            }
        }
        let pq_init_ms = t_init.elapsed().as_millis() as u64;
        let mut contracted = vec![false; n];
        let mut shortcuts: u64 = 0;
        let mut window_sc: u64 = 0;
        let mut max_sc_w: u32 = 0;
        let mut order = 0usize;
        let mut maxdeg = adj.iter().map(|a| a.len()).max().unwrap_or(0);
        let mut trend: Vec<(usize, u64, u64, u64, usize, u64, u32)> = Vec::new();
        let re = report_every.max(1);
        let start = Instant::now();
        while let Some(Reverse((ed, v))) = pq.pop() {
            if contracted[v] {
                continue;
            }
            if start.elapsed().as_secs_f64() > timecap_s {
                break;
            }
            let cur = cch_edge_diff(&adj, v, witness_limit);
            if cur > ed {
                pq.push(Reverse((cur, v)));
                continue;
            }
            let nb: Vec<(usize, u32)> = adj[v].iter().map(|(&k, &w)| (k, w)).collect();
            for i in 0..nb.len() {
                for j in (i + 1)..nb.len() {
                    let (u, w) = (nb[i].0, nb[j].0);
                    let need = nb[i].1 + nb[j].1;
                    if !cch_witness(&adj, u, w, v, need, witness_limit) {
                        let cw = adj[u].get(&w).copied().unwrap_or(u32::MAX);
                        if cw == u32::MAX {
                            edges_remaining += 1; // a genuinely new shortcut edge
                        }
                        if cw > need {
                            adj[u].insert(w, need);
                            adj[w].insert(u, need);
                        }
                        shortcuts += 1;
                        window_sc += 1;
                        if need > max_sc_w {
                            max_sc_w = need;
                        }
                    }
                }
            }
            edges_remaining -= nb.len() as u64; // v's incident edges leave the live graph
            for (u, _) in &nb {
                adj[*u].remove(&v);
            }
            adj[v].clear();
            contracted[v] = true;
            live_nodes -= 1;
            order += 1;
            let d = nb.iter().map(|(u, _)| adj[*u].len()).max().unwrap_or(0);
            if d > maxdeg {
                maxdeg = d;
            }
            if order % re == 0 {
                let max_rem = adj.iter().map(|a| a.len()).max().unwrap_or(0);
                let mean_rem_x100 = if live_nodes > 0 {
                    (edges_remaining * 2 * 100) / live_nodes as u64
                } else {
                    0
                };
                trend.push((
                    order,
                    shortcuts,
                    window_sc,
                    edges_remaining,
                    max_rem,
                    mean_rem_x100,
                    max_sc_w,
                ));
                window_sc = 0;
            }
        }
        (shortcuts, maxdeg, order, pq_init_ms, trend)
    }))
}

#[pymodule]
fn edgis_route(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(graph_search_range, m)?)?;
    m.add_function(wrap_pyfunction!(graph_search_range_debug, m)?)?;
    m.add_function(wrap_pyfunction!(graph_search_fuel, m)?)?;
    m.add_function(wrap_pyfunction!(graph_search_fuel_debug, m)?)?;
    m.add_function(wrap_pyfunction!(csr_search, m)?)?;
    m.add_function(wrap_pyfunction!(csr_search_mmap, m)?)?;
    m.add_function(wrap_pyfunction!(ondemand_search, m)?)?;
    m.add_function(wrap_pyfunction!(backward_min_jumps, m)?)?;
    m.add_function(wrap_pyfunction!(backward_fuel_field, m)?)?;
    m.add_function(wrap_pyfunction!(boundary_mask, m)?)?;
    m.add_function(wrap_pyfunction!(cch_contract, m)?)?;
    m.add_function(wrap_pyfunction!(debug_within, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
