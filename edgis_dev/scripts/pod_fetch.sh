#!/bin/sh
# Forced-command dispatcher for the restricted edgis-solve-pod key.
#   (no arg)      -> neutron index snapshot (fetch-snapshot pods)
#   oracle-bundle -> Oracle tar (code + kernel + layers)
# (oracle-snapshot + put-hfield removed 2026-12-08: the per-dest hfield cache they
#  served is obsolete -- the kernel's parallel BFS builds the field fast per-route.)
case "$SSH_ORIGINAL_COMMAND" in
  oracle-bundle) exec cat /mnt/data/trilateration/edgis_dev/cache/oracle_pod_bundle.tar ;;
  *) exec cat /mnt/data/trilateration/neutron_index.npz ;;
esac
