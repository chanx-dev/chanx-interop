#!/bin/sh
# Builds the Rust twin and layerpeer into .build/rs/ from the crates.io release, or from the
# chanx-rs checkout in $CHANX_RS through a cargo patch on a copy (rs/Cargo.lock is left alone).
set -eu
cd "$(dirname "$0")"
here="$PWD"
out="$here/../.build/rs"
mkdir -p "$out"
if [ -n "${CHANX_RS:-}" ]; then
	repo="$(cd "$CHANX_RS" && pwd)"
	rm -rf "$out/src" && mkdir -p "$out/src"
	cp -R Cargo.toml Cargo.lock src "$out/src/"
	cd "$out/src"
	set --
	for crate in chanx chanx-axum chanx-layers chanx-macros chanx-protocol; do
		set -- "$@" --config "patch.crates-io.$crate.path=\"$repo/crates/$crate\""
	done
	cargo build -q "$@" --target-dir "$here/target"
else
	cargo build -q --target-dir "$here/target"
fi
cp "$here/target/debug/twin" "$here/target/debug/layerpeer" "$here/target/debug/client" "$out/"
