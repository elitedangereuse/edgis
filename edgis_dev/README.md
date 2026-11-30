# edgis_dev: Engine-A route-plotter investigation (2026-11)

Research/measurement harness for the on-demand exact plotter ("Oracle"). Not production.
Scripts run against the braben DB + neutron index + cached M-dwarf refuel layers
(edgis_dev/cache/*.npz, gitignored; rebuild via build_mlayer.py).

Key findings (full detail in session memory):
- Route-scoping (a 1500-2000ly tube with full off-axis connectivity) bounds every route to
  ~2M nodes; no geometric spanner needed.
- Adaptive M-dwarf refuel layer: spacing must co-vary with ship reach (kept-to-kept <= reach).
- neighbor_cap=64 is fuel-blind and PATHOLOGICAL for big tanks (thrash); cap~512 fixes it
  (caspian Sol->Beagle 338s to 0s). Likely why on-demand was shelved as "too slow".
- Segmentation of long routes = ~20x speed win (split at a midpoint scoopable, refuel handoff).
- Oracle is at spansh parity out to ~45kly (ship-independent); residual gap is the deep rim.
