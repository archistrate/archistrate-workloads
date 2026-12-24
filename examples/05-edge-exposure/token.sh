#!/usr/bin/env bash
# Print an access token for the edge of example 05-edge-exposure, as yourself: open the
# URL it shows, sign in and approve. Needs no cluster access. Your user must be in the
# group ex-05-edge-exposure-users. The token lives for 5 minutes (the realm's default).
#
#   TOKEN="$(examples/05-edge-exposure/token.sh)"
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"
ex_require curl jq
ex_oidc_device_token "$CLIENT"
