#!/bin/sh
# Builds the Go twin and layerpeer into .build/go/ from the release in go.mod, or from the
# chanx-go checkout in $CHANX_GO through a throwaway go.work (nothing is written to go/).
set -eu
cd "$(dirname "$0")"
out="$PWD/../.build/go"
mkdir -p "$out"
if [ -n "${CHANX_GO:-}" ]; then
	repo="$(cd "$CHANX_GO" && pwd)"
	printf 'go %s\n\nuse (\n\t%s\n\t%s\n\t%s\n\t%s\n)\n' "$(go env GOVERSION | sed 's/^go//')" "$PWD" "$repo" "$repo/layers" "$repo/layers/redis" >"$out/go.work"
	export GOWORK="$out/go.work"
fi
go build -o "$out/" ./cmd/...
