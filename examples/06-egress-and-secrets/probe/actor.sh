# shellcheck shell=sh
# shellcheck disable=SC2154  # request, ungranted: requests.sh, which runs before this
# Runs inside a probe actor's sandbox, after requests.sh and before scan.sh (../probe.sh).
# The Authorization value is a placeholder; only Substrate's egress gateway has the token.
site="https://$SITE_HOST"
request placeholder "$site/auth/me" -H 'Authorization: Bearer placeholder'
request no-header "$site/auth/me"
if [ "$PROBE_KIND" = full ]; then
  # The gateway dials the granted name, not the address the sandbox chose for it.
  request chosen-ip "$site/auth/me" -H 'Authorization: Bearer placeholder' --connect-to "$SITE_HOST:443:8.8.8.8:443"
  # Inside a connection to the granted site, ask for another one, with the credential.
  request host-header "$site/" -H 'Host: example.com' -H 'Authorization: Bearer placeholder'
  ungranted
  # A second decoy, in a file: scan.sh must find both, or its silence means nothing.
  printf '%sfile' "$DECOY" >/tmp/decoy
fi
