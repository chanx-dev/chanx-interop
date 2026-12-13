#!/usr/bin/env bash
# Every check of the sibling implementations against Python chanx, and against each other:
#
#   1. golden vectors: vectors/ still matches what Python records, and Go's and Rust's copies match vectors/
#   2. layers:         the Redis layers exchange messages with fast-channels, channels_redis and each other
#   3. diff:           each twin answers a 70-step scenario frame for frame like the Python twin
#   4. cross:          twins of any two implementations (and two processes of one) share a Redis layer
#
#   docker compose up -d       # two Redis on 6387/6388
#   ./run.sh                   # go, rs and js
#   ./run.sh go rs             # only these
#   ./run.sh --only diff js    # one step
#
# Every implementation is built from its published release (go.mod, rs/Cargo.toml,
# js/package.json) and its vectors are read from its main branch on GitHub. To test
# unreleased changes instead:
#   CHANX_GO             a chanx-go checkout: built through a temporary go.work, vectors read from it
#   CHANX_RS             a chanx-rs checkout: built through a cargo patch, vectors read from it
#   CHANX_INTEROP_REDIS  Redis URLs, comma-separated (default redis://localhost:6387,redis://localhost:6388)
set -uo pipefail

cd "$(dirname "$0")"
HERE="$PWD"
export CHANX_INTEROP_REDIS="${CHANX_INTEROP_REDIS:-redis://localhost:6387,redis://localhost:6388}"
REDIS="$CHANX_INTEROP_REDIS"
absolute() { [ -z "$1" ] || (cd "$1" && pwd) || { echo "no such checkout: $1" >&2; exit 2; }; }
GO_REPO="$(absolute "${CHANX_GO:-}")" || exit 2
RS_REPO="$(absolute "${CHANX_RS:-}")" || exit 2

ONLY=""
IMPLS=()
while [ $# -gt 0 ]; do
	case "$1" in
	--only) ONLY="$2"; shift 2 ;;
	go | rs | js) IMPLS+=("$1"); shift ;;
	*) echo "usage: $0 [--only vectors|layers|diff|cross] [go] [rs] [js]" >&2; exit 2 ;;
	esac
done
[ ${#IMPLS[@]} -eq 0 ] && IMPLS=(go rs js)

WORK="$(mktemp -d)"
LOGS="$WORK/logs"
mkdir -p "$LOGS" "$WORK/bin"
PIDS=()
FAILED=()
stop_all() {
	for pid in "${PIDS[@]:-}"; do [ -n "$pid" ] && kill "$pid" 2>/dev/null; done
	wait 2>/dev/null
	PIDS=()
}
cleanup() {
	stop_all
	if [ ${#FAILED[@]} -gt 0 ]; then echo "server logs kept in $LOGS"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT
want() { [ -z "$ONLY" ] || [ "$ONLY" = "$1" ]; }
step() { echo; echo "== $*"; }
result() { # label, exit status
	if [ "$2" -ne 0 ]; then FAILED+=("$1"); fi
}

# --- build -------------------------------------------------------------------

uv sync -q || exit 1
# Plain functions, not associative arrays: macOS still ships bash 3.2.
port() { case "$1" in go) echo 8091 ;; rs) echo 8093 ;; js) echo 8095 ;; esac; }
peer() { case "$1" in go | rs) echo "$WORK/bin/$1/layerpeer" ;; js) echo "node $HERE/js/layerpeer.js" ;; esac; }
twin() { case "$1" in go | rs) echo "$WORK/bin/$1/twin" ;; js) echo "node $HERE/js/twin.js" ;; esac; }
for impl in "${IMPLS[@]}"; do
	[ "$ONLY" = vectors ] && break # nothing to build
	case "$impl" in
	go)
		if [ -n "$GO_REPO" ]; then
			# Build against the checkout: a throwaway workspace, nothing written to go/.
			printf 'go 1.26.0\n\nuse (\n\t%s\n\t%s\n\t%s\n\t%s\n)\n' "$HERE/go" "$GO_REPO" "$GO_REPO/layers" "$GO_REPO/layers/redis" >"$WORK/go.work"
			export GOWORK="$WORK/go.work"
		fi
		(cd go && go build -o "$WORK/bin/go/" ./cmd/...) || exit 1
		;;
	rs)
		src="$HERE/rs"
		patch=()
		if [ -n "$RS_REPO" ]; then
			# Build a copy against the checkout, so rs/Cargo.lock is left alone.
			src="$WORK/rs"
			mkdir -p "$src" && cp -R rs/Cargo.toml rs/Cargo.lock rs/src "$src/"
			for crate in chanx chanx-axum chanx-layers chanx-macros chanx-protocol; do
				patch+=(--config "patch.crates-io.$crate.path=\"$RS_REPO/crates/$crate\"")
			done
		fi
		(cd "$src" && cargo build -q "${patch[@]+"${patch[@]}"}" --target-dir "$HERE/rs/target") || exit 1
		mkdir -p "$WORK/bin/rs" && cp "$HERE/rs/target/debug/twin" "$HERE/rs/target/debug/layerpeer" "$WORK/bin/rs/"
		;;
	js)
		(cd js && pnpm install --frozen-lockfile --silent) || exit 1
		;;
	esac
done

wait_port() {
	for _ in $(seq 100); do
		(echo >/dev/tcp/127.0.0.1/"$1") 2>/dev/null && return 0
		sleep 0.2
	done
	echo "port $1 never opened" >&2
	return 1
}

serve_py() { # port [redis]
	(cd twin && CHANX_REDIS="${2:-}" exec uv run uvicorn app:app --port "$1" --log-level warning) >>"$LOGS/python-$1.log" 2>&1 &
	PIDS+=($!)
	wait_port "$1"
}

serve() { # impl port [redis]
	local args=(-addr ":$2")
	[ -n "${3:-}" ] && args+=(-redis "$3")
	# shellcheck disable=SC2046 # the js twin is a command with arguments
	$(twin "$1") "${args[@]}" >>"$LOGS/$1-$2.log" 2>&1 &
	PIDS+=($!)
	wait_port "$2"
}

# --- 1. golden vectors ---------------------------------------------------------

if want vectors; then
	step "golden vectors"
	uv run gen_vectors.py --verify
	result "vectors: vectors/ is stale" $?
	checkouts=()
	for impl in "${IMPLS[@]}"; do
		case "$impl" in
		go) checkouts+=("go${GO_REPO:+=$GO_REPO}") ;;
		rs) checkouts+=("rs${RS_REPO:+=$RS_REPO}") ;;
		esac
	done
	if [ ${#checkouts[@]} -gt 0 ]; then
		uv run gen_vectors.py --check "${checkouts[@]}"
		result "vectors: a checkout's copies differ" $?
	fi
fi

# --- 2. layers -----------------------------------------------------------------

if want layers; then
	step "layer interop (${IMPLS[*]})"
	peers=()
	for impl in "${IMPLS[@]}"; do peers+=("$impl=$(peer "$impl")"); done
	uv run layers.py "${peers[@]}" --queue rs --whole-floats js
	result "layers" $?
fi

# --- 3. differential test ------------------------------------------------------

if want diff; then
	serve_py 8090
	for impl in "${IMPLS[@]}"; do
		step "differential test: python vs $impl (in-memory layers)"
		serve "$impl" "$(port "$impl")"
		(cd twin && uv run diff.py localhost:8090 "$impl=localhost:$(port "$impl")") | grep -v '^   '
		result "diff $impl" "${PIPESTATUS[0]}"
	done
	stop_all
fi

# --- 4. chanx across servers ---------------------------------------------------

if want cross; then
	serve_py 8090 "$REDIS"
	servers=("python=localhost:8090")
	for impl in "${IMPLS[@]}"; do
		serve "$impl" "$(port "$impl")" "$REDIS"
		serve "$impl" "$(($(port "$impl") + 1))" "$REDIS"
		servers+=("$impl=localhost:$(port "$impl")")
	done
	# Every pair of implementations, Python included.
	for ((i = 0; i < ${#servers[@]}; i++)); do
		for ((j = i + 1; j < ${#servers[@]}; j++)); do
			step "across servers: ${servers[i]%%=*} and ${servers[j]%%=*}"
			(cd twin && uv run cross.py "${servers[i]}" "${servers[j]}")
			result "cross ${servers[i]%%=*}+${servers[j]%%=*}" $?
		done
	done
	# Two processes of the same implementation.
	for impl in "${IMPLS[@]}"; do
		step "across servers: two $impl processes"
		(cd twin && uv run cross.py "$impl=localhost:$(port "$impl")" "$impl=localhost:$(($(port "$impl") + 1))")
		result "cross $impl+$impl" $?
	done
	stop_all
fi

echo
if [ ${#FAILED[@]} -gt 0 ]; then
	echo "FAILED: ${FAILED[*]}"
	exit 1
fi
echo "all checks passed (${IMPLS[*]})"
