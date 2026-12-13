#!/bin/sh
# Installs the published @chanx-js packages pinned in package.json.
set -eu
cd "$(dirname "$0")"
pnpm install --frozen-lockfile --silent
