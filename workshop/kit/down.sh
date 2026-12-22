#!/usr/bin/env bash
# Stop every kit service, whatever profile started it, and remove its containers and volumes.
# Your work directory (workshop/work) stays; ./workshop/reset.sh empties it.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
compose --profile '*' down --volumes --remove-orphans
