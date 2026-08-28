#!/usr/bin/env bash
# Shell wrapper script to generate self-signed CA and signed cert/key pairs for DistriCache mTLS

set -e

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
node "$DIR/gen-certs.js"
