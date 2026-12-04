#!/usr/bin/env bash
# The library crate, with every feature, builds none of the proxy's stack: that lives in
# deltapack-cli (cli/). Fails if the runtime, HTTP client or server, or CLI parser comes back.
set -euo pipefail
deps=$(cargo tree --locked -p deltapack --all-features -e normal --prefix none --format '{p}' | cut -d' ' -f1 | sort -u)
bad=$(grep -xE 'tokio|hyper|hyper-util|reqwest|tokio-tungstenite|clap|tracing-subscriber' <<< "$deps" || true)
[ -z "$bad" ] || { echo "the library pulls in the proxy's dependencies:"; echo "$bad"; exit 1; }
echo "the library builds without the proxy's dependencies"
