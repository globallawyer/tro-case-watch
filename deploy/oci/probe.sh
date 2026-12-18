#!/bin/bash
set -eu
docker exec -i oci-worker-1 node --input-type=module - < "$(dirname "$0")/probe.mjs"
