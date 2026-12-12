#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOWORK=off
if [[ -n "${GOWEBSOCKET_VERSION:-}" ]]; then
  module=github.com/assurrussa/gowebsocket
  (
    cd "$work"
    export GOBIN="$work" GOPRIVATE= GONOPROXY= GONOSUMDB= GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
    export GOCACHE="$work/build" GOMODCACHE="$work/mod" GOFLAGS="-modcacherw"
    go install "$module/cmd/gowebsocket@$GOWEBSOCKET_VERSION"
    go version -m ./gowebsocket | awk -v mod="$module" -v version="$GOWEBSOCKET_VERSION" '
      $1 == "mod" && $2 == mod && $3 == version { print; found=1 }
      $1 == "=>" { replaced=1 }
      END { exit (!found || replaced) }
    '
  )
else
  go build -o "$work/gowebsocket" ./cmd/gowebsocket
fi
go build -o "$work/demo" ./examples/echo
cp examples/echo/{index.html,style.css,app.js,package.json,package-lock.json,test.mjs} "$work/"
cd "$work"
npm ci --ignore-scripts --no-audit --no-fund
if [[ "$1" == test-echo ]]; then
  ./node_modules/.bin/playwright install chromium --only-shell
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
    -subj /CN=127.0.0.1 -addext subjectAltName=IP:127.0.0.1 -keyout key.pem -out cert.pem
  node test.mjs
else
  ./demo
fi
