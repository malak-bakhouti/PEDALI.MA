#!/usr/bin/env bash
# Copie data/trips_history.jsonl dans MinIO : s3a://lake/bronze/history/ (Partie 2 du sujet).
# Usage : bash scripts/load_history.sh   (cluster Docker demarre, reseau pedali-net)
# Les identifiants viennent de l'environnement ou, a defaut, de docker/.env.
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [ -z "${MINIO_ROOT_USER:-}" ] || [ -z "${MINIO_ROOT_PASSWORD:-}" ]; then
  [ -f "$ROOT/docker/.env" ] || { echo "docker/.env introuvable : copier docker/.env.example et le renseigner" >&2; exit 1; }
  set -a; . "$ROOT/docker/.env"; set +a
fi
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER non defini}" "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD non defini}"
USER_="$MINIO_ROOT_USER"; PASS_="$MINIO_ROOT_PASSWORD"
MSYS_NO_PATHCONV=1 docker run --rm --network pedali-net -v "$ROOT/data:/data:ro" \
  -e MC_HOST_l="http://$USER_:$PASS_@pedali-minio:9000" cgr.dev/chainguard/minio-client:latest \
  cp /data/trips_history.jsonl /data/stations.json l/lake/bronze/history/
MSYS_NO_PATHCONV=1 docker run --rm --network pedali-net \
  -e MC_HOST_l="http://$USER_:$PASS_@pedali-minio:9000" cgr.dev/chainguard/minio-client:latest ls l/lake/bronze/history/
