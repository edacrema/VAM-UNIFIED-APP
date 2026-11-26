#!/usr/bin/env bash
# Local Docker or Cloud Build only. No cloud credentials and no backend calls.
set -euo pipefail
: "${MFI_FRONTEND_IMAGE:?Frontend image is required}"
: "${MFI_EXPECTED_API_BASE_URL:?Expected API origin is required}"
container_id="$(docker run --detach --network=none --read-only \
    --tmpfs /tmp:rw,noexec,nosuid,size=16m "$MFI_FRONTEND_IMAGE")"
trap 'docker rm --force "$container_id" >/dev/null' EXIT
docker exec --interactive \
    --env "EXPECTED_API_BASE_URL=$MFI_EXPECTED_API_BASE_URL" \
    "$container_id" /bin/sh -s < scripts/frontend_container_probe.sh
