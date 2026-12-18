#!/usr/bin/env python3
"""Profile route solves function by function (cProfile), off the live service.

Run it on the server from the deployed directory, so it imports the same
systems.py / routing.py and reads the same .env (DB, Redis). It builds the
neutron index once in THIS process (the live service is untouched apart from
the CPU and the ~3 GB this process uses), then solves each route under cProfile
by calling the solver directly: nothing goes to the route trace or the cache.

  cd /mnt/data/trilateration && python3 /tmp/route_profile.py \\
      --route "Sol|Beagle Point|70" --route "Cubeo|Col 173 Sector LJ-F c12-0|50"

For each route: wall time, the solver's own breakdown (cpu/db/wait), and the
top functions by own time and by cumulative time. The raw stats are saved as
/tmp/route_profile_<n>.prof (open with snakeviz or pstats).
"""

from __future__ import annotations

import argparse
import asyncio
import cProfile
import io
import os
import pstats
import sys
import time


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--route", action="append", required=True,
                        help='"From|To|range", repeatable')
    parser.add_argument("--top", type=int, default=25)
    parser.add_argument("--out-dir", default="/tmp")
    args = parser.parse_args()

    # Import the deployed module as a library: no startup hooks run (no uvicorn),
    # no background index build, and traces would go to a scratch file.
    os.environ["ROUTE_PREBUILD"] = "0"
    os.environ.setdefault("ROUTE_TRACE_FILE", os.path.join(args.out_dir, "route_profile_trace.jsonl"))
    sys.path.insert(0, os.getcwd())
    import systems  # noqa: E402  (the deployed systems.py in the cwd)

    t0 = time.perf_counter()
    systems._build_neutron_index()
    index = systems._neutron_index
    if index is None:
        print(f"index build failed: {systems._neutron_index_error}", file=sys.stderr)
        return 1
    print(f"index: {index.count} neutron stars in {time.perf_counter() - t0:.0f}s\n", flush=True)

    for n, spec in enumerate(args.route, 1):
        frm, to, rng = spec.split("|")
        src, _, _, _ = asyncio.run(systems._resolve_route_endpoint(frm))
        dst, _, _, _ = asyncio.run(systems._resolve_route_endpoint(to))
        prof = cProfile.Profile()
        t1 = time.perf_counter()
        prof.enable()
        result = systems._solve_route_sync(src, dst, float(rng), None)
        prof.disable()
        wall = time.perf_counter() - t1
        path = os.path.join(args.out_dir, f"route_profile_{n}.prof")
        prof.dump_stats(path)

        jumps = result.get("total_jumps") if result else None
        breakdown = (result or {}).get("_prof", {})
        print(f"===== {frm} -> {to} @ {rng} LY: {jumps} jumps, {wall:.1f}s wall "
              f"(cProfile adds overhead) | {breakdown}", flush=True)
        for order in ("tottime", "cumulative"):
            buf = io.StringIO()
            stats = pstats.Stats(prof, stream=buf).strip_dirs().sort_stats(order)
            stats.print_stats(args.top)
            body = buf.getvalue()
            # Keep only the table (drop pstats' header lines).
            table = body[body.find("   ncalls"):] if "   ncalls" in body else body
            print(f"--- top {args.top} by {order}\n{table}", flush=True)
        print(f"(saved {path})\n", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
