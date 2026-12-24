# shellcheck shell=sh
# Look for tokens in a sandbox: the environment and command line of every process, and
# every file. verify.sh runs it in a probe actor and, through the bash tool, in the
# Agent's own sandbox. It must not be told what to look for, or it would bring the token
# in itself. So it looks for anything shaped like a JWT and prints only digests:
#   SCAN <sha256 of a token found>     then: SCAN done
# NULs separate environment entries, and BusyBox grep stops at them. `tail -v` puts a header
# between files: after plain `cat`, a token at the end of a file without a newline would
# run into the next file and get another digest. No comments below.
{ cat /proc/[0-9]*/environ /proc/[0-9]*/cmdline; find "${SCAN_ROOT:-/}" \( -path /proc -o -path /sys -o -path /dev \) -prune -o -type f -exec tail -v -c +1 {} +; } 2>/dev/null \
  | tr '\000' '\n' | grep -aoE 'eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+' | sort -u \
  | while read -r token; do echo "SCAN $(printf %s "$token" | sha256sum | cut -c 1-64)"; done
echo "SCAN done"
