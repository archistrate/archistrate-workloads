#!/usr/bin/env bash
# A2: who may do what, and a client that outlives its token.
#
# The brokers refuse a wrong topic, a wrong principal and a missing token. Then the
# lab client's access tokens get a 60-second lifetime in Keycloak, and one producer
# writes for several lifetimes over the same connections.
#
# Usage: experiments/A2.sh [--ttl-s 60] [--for-s 200]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
TTL_S=60 FOR_S=200
xp_options "TTL_S FOR_S" "$@"

xp_begin A2 "ACLs, and tokens that expire"
xp_book "ch. 11 (SASL/OAUTHBEARER, re-authentication, ACLs)"
xp_predict "Authorization is per principal and resource: a valid identity writing to somebody else's topic gets TOPIC_AUTHORIZATION_FAILED, a client without a valid token doesn't get that far. A connection isn't trusted for ever: the broker gives a session the token's lifetime (at most connections.max.reauth.ms) and closes it unless the client authenticates again. librdkafka does, with a fresh token, on the same connection: no error, no reconnect."
xp_param "Probes" "market-sim → \`app-events\`; auditor (read only) → trades; an unsigned token"
xp_param "Token lifetime" "$TTL_S s for client \`$(client_id lab)\`; one producer, one record a second for $FOR_S s"

ex_kafka_ca_secret "$JOB_CA_SECRET"
probe() { # <key> <command...>: did ex11-lab see what it expected?
  local key="$1"; shift
  if "$@" >"$XP_JAR/probe.txt" 2>&1; then xp_value "$key" true; else xp_value "$key" false; cat "$XP_JAR/probe.txt" >&2; fi
}
xp_step "Three probes that must fail"
probe foreign_topic lab market-sim produce --topic app-events --expect denied
probe read_only_principal lab auditor produce --topic "$XP_TRADES" --expect denied
probe no_token lab_unauthenticated connect --expect auth-failed

xp_topic "" 1; TOPIC="$XP_TOPIC"
ex_kc_login
kc_client="$(ex_kcadm get clients -r "$EX_KC_REALM" -q "clientId=$(client_id lab)" --fields id --format csv --noquotes | tr -d '\r')"
[[ -n "$kc_client" ]] || ex_die "Keycloak has no client $(client_id lab)."
lifespan() { ex_kcadm update "clients/$kc_client" -r "$EX_KC_REALM" -s "attributes.\"access.token.lifespan\"=${1:-}"; } # empty: the realm's default
xp_defer lifespan
xp_step "Access tokens of $(client_id lab) live $TTL_S s"
lifespan "$TTL_S" || ex_die "changing the token lifetime failed."
xp_value lifespan "$(ex_kcadm get "clients/$kc_client" -r "$EX_KC_REALM" | jq '.attributes["access.token.lifespan"] | tonumber')"
xp_step "One producer writes for $FOR_S s"
xp_value reauth "$(EX_KAFKA_JOB_TIMEOUT=$(( FOR_S + 120 )) xp_lab lab reauth --topic "$TOPIC" --seconds "$FOR_S")" || ex_die "the producer job failed."
xp_step "Done"

xp_jq '"| | |", "|---|---|", "| Token lifetime | \(.lifespan) s |", "| Written for | \(.reauth.seconds) s |", "| Acknowledged | \(.reauth.acked) of \(.reauth.sent) |",
  "| Connections closed after the first 10 s | \(.reauth.disconnects_after_settling) |", "| Client errors | \(.reauth.client_errors | length) |"' | xp_observe

xp_check "a foreign topic is refused" '.foreign_topic' '"TOPIC_AUTHORIZATION_FAILED: \(.foreign_topic)"'
xp_check "a read-only principal can't write" '.read_only_principal' '"TOPIC_AUTHORIZATION_FAILED: \(.read_only_principal)"'
xp_check "no valid token, no connection" '.no_token' '"SASL authentication failed: \(.no_token)"'
xp_check "the producer outlived its token at least twice" ".lifespan == $TTL_S and .reauth.seconds > 2 * .lifespan" '"\(.reauth.seconds) s with tokens of \(.lifespan) s"'
xp_check "every record was acknowledged" '.reauth.acked == .reauth.sent and (.reauth.failed | length) == 0' '"\(.reauth.acked) of \(.reauth.sent)"'
xp_check "over the same connections: it re-authenticated, it didn't reconnect" '.reauth.disconnects_after_settling == 0' '.reauth | {disconnects_after_settling, client_errors}'

xp_why "What limits the damage of a leaked token here, and of a leaked client secret? What does revoking a client in Keycloak do to a connection that is open?"
xp_takeaway "short tokens plus re-authentication bound how long a revoked client keeps its connection; test clients past the token lifetime before production, an hour-long soak hides nothing shorter."
xp_finish
