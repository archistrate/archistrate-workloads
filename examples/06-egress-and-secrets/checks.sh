# shellcheck shell=bash
# ---------------------------------------------------------------------------
# The part of verify.sh that needs only Substrate and the outside site: no Argo CD,
# Keycloak, kagent or model. Sourced after lib.sh, with TMP set to a private directory
# and TOKEN to the stored token. No check prints the token.
# ---------------------------------------------------------------------------

UNGRANTED=(other-site subdomain plain-http ip-https ip-http other-site-ip cluster-ip dns)

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

# answer <file> <request>: "<status> <answer>" of a probe's request, also shown.
answer() {
  local line
  line="$(sed -n "s/^PROBE $2 //p" "$1")"
  printf '    %s: %s\n' "$2" "${line:-no answer}" | cut -c 1-150 >&2
  printf '%s\n' "$line"
}
answers() { # <file> <request> <regex>
  local line; line="$(answer "$1" "$2")"
  grep -qE "$3" <<<"$line"
}

# The site's answer names the token's user, which the sandbox was never told.
site_user_answered() { # <file> <request>
  answers "$1" "$2" "^200 .*\"firstName\":\"$(token_claim "$TOKEN" firstName)\",\"lastName\":\"$(token_claim "$TOKEN" lastName)\""
}
# The egress gateway answers a refused HTTP request itself. A refused TLS connection or
# name lookup gets no answer at all (curl's status 000).
DENIED='^403 actor egress policy denied$'
all_blocked() {
  local request blocked=0
  for request in "${UNGRANTED[@]}"; do answers "$TMP/granted" "$request" "^000 |$DENIED" || blocked=1; done
  return "$blocked"
}
all_reachable_from_pod() {
  local request
  for request in "${UNGRANTED[@]}"; do answers "$TMP/pod" "$request" '^[1-5][0-9][0-9] ' || return 1; done
}
# The sandbox reaches the site, but any request that needs the credential is refused.
credential_refused() { # <file>
  answers "$1" no-header '^401 .*Access Token is required' && answers "$1" placeholder "$DENIED"
}

# scan_clean <file> <decoy...>: the scan finished, found every decoy, and not the token.
scan_clean() {
  local file="$1" decoy; shift
  grep -q '^SCAN done$' "$file" || { echo "    the scan didn't finish" >&2; return 1; }
  for decoy in "$@"; do
    grep -qxF "SCAN $(sha256 "$decoy")" "$file" || { echo "    the scan missed a decoy, so it proves nothing" >&2; return 1; }
  done
  ! grep -qxF "SCAN $(sha256 "$TOKEN")" "$file" || { echo "    the scan found the token" >&2; return 1; }
  echo "    tokens found: $(grep -cE '^SCAN [0-9a-f]{64}$' "$file"), of which decoys: $#" >&2
}
# scan_lines <file>: the SCAN lines of a model's reply, whatever it put around them.
scan_lines() { grep -oE 'SCAN ([0-9a-f]{64}|done)' "$1" || true; }
# mentions_token <file>: also its signature alone, the part that makes it a credential.
mentions_token() { grep -qF -e "$TOKEN" -e "${TOKEN##*.}" "$1"; }
no_token_in() { # <file> [text the file must contain, so an empty or wrong file fails]
  [[ -s "$1" ]] && grep -qF -- "${2:-}" "$1" && ! mentions_token "$1"
}
# policy_grants_only_site <file> <expected policy JSON>: an actor's egress policy contains
# the expected rules as they are. Of its other rules, only the model's is outside the cluster.
policy_grants_only_site() {
  local outside
  outside="$(jq -r '[.rules[] | (.http // .https // .tlsPassthrough).hostnames[]] | unique[]
    | select(endswith(".svc.cluster.local") or endswith(".svc") | not)' "$1")" || return 1
  echo "    outside the cluster: ${outside//$'\n'/, }" >&2
  jq -e --argjson want "$2" --arg model "$MODEL_HOST" --arg outside "$outside" '
      def norm: walk(if type == "object" and has("header") then .header |= ascii_downcase else . end);
      ([.rules[] | norm] as $have | all($want.rules[] | norm; . as $r | any($have[]; . == $r)))
      and (($outside | split("\n")) - [$model, ($want.rules[].https.hostnames[])] == [])' "$1" >/dev/null
}
substrate_logs_clean() {
  local app
  for app in atenet-egress k8s-credential-provider; do
    kubectl -n ate-system logs -l "app=$app" --all-containers --tail=-1 >"$TMP/$app.log" || return 1
    no_token_in "$TMP/$app.log" || return 1
  done
}

probe_to() { # <name> <atespace> <kind> <egress policy JSON>
  probe_actor "$@" >"$TMP/$1"
}
# With a Secret of its own: if the platform's Role let it through, this check would send it out.
other_secret_probe() { # <egress policy JSON>
  kubectl -n "$EX_NAMESPACE" create secret generic "$PROBE_SECRET" --from-literal=token=not-a-credential --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null || return 1
  probe_to other-secret "$EX_NAMESPACE" site "$1"  # its cleanup deletes the Secret
}
pod_to() { probe_pod >"$TMP/pod"; }

egress_checks() {
  local policy no_credential other_secret
  policy="$(egress_policy)"
  no_credential="$(jq -c 'del(.rules[].https.effects)' <<<"$policy")"
  other_secret="$(jq -c --arg uri "ate-secret://k8s.io/default/$EX_NAMESPACE/$PROBE_SECRET/token" \
    '.rules[].https.effects.replaceHeaders[].credentialUri = $uri' <<<"$policy")"
  PROBE_DECOY="$(new_decoy)"

  ex_log "The granted site, from a sandbox that sends a placeholder"
  check "the probe ran with this example's EgressPolicy" probe_to granted "$EX_NAMESPACE" full "$policy"
  check "the site accepts the call: it got the real token" site_user_answered "$TMP/granted" placeholder
  check "without the header nothing is added, and the site refuses (401)" answers "$TMP/granted" no-header '^401 .*Access Token is required'
  check "the probe ran with the same grant, but no credential" probe_to no-credential "$EX_NAMESPACE" site "$no_credential"
  check "then the site sees the placeholder and refuses it (401)" answers "$TMP/no-credential" placeholder '^401 .*Invalid/Expired Token'

  ex_log "The token in the sandbox"
  check "environment and files hold two planted decoys, and not the token" scan_clean "$TMP/granted" "$PROBE_DECOY" "${PROBE_DECOY}file"
  check "the sandbox's logs don't contain it" no_token_in "$TMP/granted.log" "PROBE placeholder 200"
  check "nor do the logs of the egress gateway and the credential provider" substrate_logs_clean

  ex_log "Everything else, from the same sandbox"
  check "no other site, subdomain, scheme, IP address or DNS server answers" all_blocked
  check "an IP address chosen by the sandbox is ignored: the granted site answers" site_user_answered "$TMP/granted" chosen-ip
  check "another Host inside a connection to the site is refused" answers "$TMP/granted" host-header "$DENIED"
  check "control: the probe pod ran, outside a sandbox" pod_to
  check "control: from that pod, every one of them answers" all_reachable_from_pod

  ex_log "Who may use the credential"
  check "the probe ran as an actor of atespace $PROBE_OTHER_ATESPACE" probe_to other-atespace "$PROBE_OTHER_ATESPACE" site "$policy"
  check "the same policy gives another atespace the site, but not the credential" credential_refused "$TMP/other-atespace"
  check "the probe ran with a policy that names another Secret" other_secret_probe "$other_secret"
  check "no other Secret of this namespace can be sent out" credential_refused "$TMP/other-secret"
}
