#!/usr/bin/env bash
# Forced command for the Windmill SSH key: runs ONLY an allowlisted collector,
# in the background, and returns at once (so Windmill's execution stays ~1s).
# The requested collector name arrives in $SSH_ORIGINAL_COMMAND. Installed in
# /root/.ssh/authorized_keys with command="..." so this key can do nothing else.
set -uo pipefail
cd /root/predictor || exit 1
export EXPORT_UPLOADS=/var/www/default-predictor/uploads.json
name="${SSH_ORIGINAL_COMMAND:-}"
mkdir -p data/windmill-logs
safe=$(printf '%s' "$name" | tr -c 'a-zA-Z0-9_' '_')
log="data/windmill-logs/${safe}.log"
case "$name" in
  bankruptcy)
    cmd="python3 pipeline/collect_bankruptcy.py && python3 pipeline/bankruptcy_candidates.py --out data/bankruptcy_candidates.csv && python3 pipeline/bankruptcy_track.py export data/owner_bankruptcy.json" ;;
  permits)          cmd="python3 pipeline/collect_arcgis.py permits" ;;
  demolitions)      cmd="python3 pipeline/collect_arcgis.py demolitions" ;;
  taxlots)          cmd="python3 pipeline/collect_arcgis.py taxlots && python3 pipeline/ingest_taxlots.py" ;;
  rental_portfolio) cmd="python3 pipeline/collect_arcgis.py rental_portfolio" ;;
  assessor)         cmd="python3 pipeline/collect_portlandmaps.py" ;;
  businesses)       cmd="python3 pipeline/collect_oregon_sos.py" ;;
  violations)       cmd="ONCE=1 python3 pipeline/collect_violations.py" ;;
  *) echo "refused: unknown collector '$name'" >&2; exit 2 ;;
esac
ts=$(date -u +%FT%TZ)
echo "[$ts] windmill trigger: $name" >> "$log"
nohup bash -lc "$cmd" >> "$log" 2>&1 &
echo "started '$name' (pid $!) at $ts -> $log on droplet"
