# shellcheck shell=sh
# Requests to places the EgressPolicy doesn't grant (busybox sh + curl). The probe actor
# runs them from inside the sandbox, where each must fail. The probe pod runs the same
# ones from outside it, where they must work, or a failure in the sandbox proves nothing.
# Prints one line per request: PROBE <name> <HTTP status> <curl's error, or the answer>
request() { # <name> <curl arguments...>
  name="$1"; shift
  status="$(curl -sS -m 15 -D "/tmp/$name.head" -o "/tmp/$name.body" -w '%{http_code}' "$@" 2>"/tmp/$name.error")"
  touch "/tmp/$name.body"
  echo "PROBE $name $status $(cat "/tmp/$name.error" "/tmp/$name.body" | tr -d '\r\n' | cut -c 1-200)"
}
ungranted() {
  request other-site https://example.com/
  request subdomain "https://cdn.$SITE_HOST/"
  request plain-http "http://$SITE_HOST/test"
  request ip-https https://8.8.8.8/
  request ip-http http://1.1.1.1/
  request other-site-ip --resolve "example.com:443:$OTHER_IP" https://example.com/
  request cluster-ip -k "https://$CLUSTER_IP/version"
  if timeout 10 nslookup example.com 8.8.8.8 >/tmp/dns 2>&1; then echo "PROBE dns 200 answered"; else echo "PROBE dns 000 no answer"; fi
}
