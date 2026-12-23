#!/bin/sh
# Run this checkout on this machine the way production runs it:
#
#   - gunicorn serving dis_responder:app, as the container does
#   - over HTTPS, because production is HTTPS at the router and orcid.org
#     redirects only to HTTPS addresses
#   - signing in through orcid.org itself (DIS_ORCID_ENV=production), against
#     the roster in the database this checkout is configured for
#
# One-time setup:
#
#   1. The ORCID client DIS uses must list this machine's callback as a
#      redirect URI, beside the production one (orcid.org > Developer tools):
#          https://127.0.0.1:5000/login/orcid/callback
#   2. ORCID_CLIENT_ID and ORCID_CLIENT_SECRET, the pair production uses,
#      exported in your shell. They are read from the environment, asked for
#      if missing, and never written anywhere.
#
# Then:   ./run_local.sh        and open   https://127.0.0.1:5000
#
# Use 127.0.0.1, not localhost: the callback is registered for that host, the
# session cookie is scoped to it, and on macOS localhost:5000 can reach the
# AirPlay receiver instead of this server.
#
# The certificate is self-signed (made on the first run), so the browser warns
# once: Advanced, then Proceed.
#
# Optional settings, all read from the environment:
#   PORT            port to serve (5000). Another port needs its own callback
#                   registered with ORCID.
#   DIS_VENV        the virtual environment holding gunicorn (./venv)
#   DIS_LOCAL_TLS   where the certificate is kept (~/.dis-local/tls)
#   DIS_ORCID_ENV   'production' unless you say otherwise
set -e

HERE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PORT=${PORT:-5000}
VENV=${DIS_VENV:-$HERE/venv}
TLS_DIR=${DIS_LOCAL_TLS:-$HOME/.dis-local/tls}
CALLBACK="https://127.0.0.1:$PORT/login/orcid/callback"
# A relative setting means relative to where the command was typed; the server
# itself is started from this directory further down.
case "$VENV" in /*) ;; *) VENV="$PWD/$VENV" ;; esac
case "$TLS_DIR" in /*) ;; *) TLS_DIR="$PWD/$TLS_DIR" ;; esac

if [ ! -x "$VENV/bin/gunicorn" ]; then
  echo "No gunicorn in $VENV/bin. Set DIS_VENV to the virtual environment that has" >&2
  echo "requirements.txt installed (see README.md)." >&2
  exit 1
fi

# A certificate for 127.0.0.1, made once and kept outside the repository so the
# key can never be committed or copied into an image.
if [ ! -s "$TLS_DIR/cert.pem" ] || [ ! -s "$TLS_DIR/key.pem" ] \
   || ! openssl x509 -checkend 0 -noout -in "$TLS_DIR/cert.pem" >/dev/null 2>&1; then
  echo "Making a self-signed certificate for 127.0.0.1 in $TLS_DIR"
  mkdir -p "$TLS_DIR"
  chmod 700 "$TLS_DIR"
  if ! openssl req -x509 -newkey rsa:2048 -nodes -days 825 \
       -keyout "$TLS_DIR/key.pem" -out "$TLS_DIR/cert.pem" \
       -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1,DNS:localhost" \
       2>"$TLS_DIR/openssl.log"; then
    echo "openssl could not make the certificate. Its output is in $TLS_DIR/openssl.log" >&2
    exit 1
  fi
  rm -f "$TLS_DIR/openssl.log"
  chmod 600 "$TLS_DIR/key.pem"
fi

# The ORCID client. Asked for only at a terminal; the secret is not echoed.
if { [ -z "$ORCID_CLIENT_ID" ] || [ -z "$ORCID_CLIENT_SECRET" ]; } && [ -t 0 ]; then
  echo "ORCID_CLIENT_ID and ORCID_CLIENT_SECRET are not both set in this shell."
  printf "ORCID client ID (APP-..., or Return to run without ORCID sign-in): "
  read -r ORCID_CLIENT_ID || true
  ORCID_CLIENT_SECRET=
  if [ -n "$ORCID_CLIENT_ID" ]; then
    printf "ORCID client secret (not shown): "
    # Put the terminal back if the prompt is abandoned with Ctrl-C.
    trap 'stty echo; echo; exit 130' INT TERM
    stty -echo
    read -r ORCID_CLIENT_SECRET || true
    stty echo
    trap - INT TERM
    echo
  fi
fi
export ORCID_CLIENT_ID ORCID_CLIENT_SECRET
export DIS_ORCID_ENV="${DIS_ORCID_ENV:-production}"
# Always this machine's callback, whatever the shell carries: with production's
# value here, orcid.org would send the browser to the live site instead.
export DIS_ORCID_REDIRECT_URI="$CALLBACK"
# No proxy in front of a local server, and the same open pages as dis.int.
export DIS_PROXY_HOPS="${DIS_PROXY_HOPS:-0}"
export DIS_REQUIRE_SIGNIN="${DIS_REQUIRE_SIGNIN:-0}"
# HTTPS here, so the session cookie can be Secure, as it is in production.
unset DIS_ALLOW_HTTP_SESSION
export PYTHONUNBUFFERED=1

if [ -z "$DIS_SESSION_SECRET" ]; then
  DIS_SESSION_SECRET=$("$VENV/bin/python" -c "import secrets; print(secrets.token_hex(32))")
  export DIS_SESSION_SECRET
  echo "DIS_SESSION_SECRET is not set: using a new one for this run, so sign-ins"
  echo "end when the server stops."
fi

echo "Serving this checkout at https://127.0.0.1:$PORT"
if [ -n "$ORCID_CLIENT_ID" ] && [ -n "$ORCID_CLIENT_SECRET" ]; then
  echo "ORCID sign-in: $DIS_ORCID_ENV, returning to $CALLBACK"
else
  echo "ORCID sign-in: off (no client ID and secret). /login offers the password form only."
fi

cd "$HERE"
# gthread, not production's sync workers: a browser talking to gunicorn directly
# opens idle connections ahead of time, and a sync worker blocks on the first
# one until it times out. --reload restarts the worker when a source file or a
# template changes, so an edit shows up on the next request.
# --no-control-socket: the control socket is a second thread in gunicorn's
# master process, and on macOS a worker forked from a threaded process is
# killed by the Objective-C runtime the first time it opens a connection. The
# first worker starts before the thread does, so it only shows on a restart.
set -- --workers 1 --worker-class gthread --threads 8 --timeout 120 \
       --reload --no-control-socket --access-logfile - --bind "127.0.0.1:$PORT" \
       --certfile "$TLS_DIR/cert.pem" --keyfile "$TLS_DIR/key.pem"
for page in "$HERE"/templates/*.html; do
  set -- "$@" --reload-extra-file "$page"
done
exec "$VENV/bin/gunicorn" "$@" dis_responder:app
