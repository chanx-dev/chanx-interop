# chanx-interop

Cross-implementation checks for [chanx](https://github.com/chanx-dev/chanx). Python chanx
is the reference; [chanx-go](https://github.com/chanx-dev/chanx-go), [chanx-rs](https://github.com/chanx-dev/chanx-rs) and [chanx-js](https://github.com/chanx-dev/chanx-js)
must match it on the wire and share a Redis channel layer with it and with each other.

| Check | What it proves | Script |
| --- | --- | --- |
| Golden vectors | Pure functions and encodings (group names, topic patterns, pyhumps, the shard ring, msgpack, JSON, Fernet, the twin's AsyncAPI document) recorded from Python; each implementation's committed copies still match | `gen_vectors.py` |
| Layers | Each Redis layer exchanges `send` / `group_send` with fast-channels and channels_redis both ways, and with every other implementation: msgpack and JSON, encrypted or not, key rotation, one or two shards | `layers.py` |
| Differential | The same app ("the twin") on each implementation answers a 70-step scenario frame for frame like the Python one | `twin/diff.py` |
| Across servers | Twins of two implementations (or two processes of one) on one Redis: group messages, channel events, topic broadcasts with `seq`, dedicated topic routes, unsubscribe | `twin/cross.py` |

## Run

Needs `uv`, Docker, and the toolchain of each implementation you check (Go 1.25+,
Rust 1.88+, Node 22+ with pnpm). No sibling checkout is needed: every implementation is
built from its published release, pinned here.

| Implementation | Release | Pinned in |
| --- | --- | --- |
| Python (reference) | `chanx` 2.15.1+, fast-channels, channels_redis | `pyproject.toml`, `uv.lock` |
| Go | `go.chanx.dev/v2` 2.3.0, `layers/v2`, `layers/redis/v2` | `go/go.mod` |
| Rust | `chanx` 0.1.0, `chanx-axum`, `chanx-layers` (crates.io) | `rs/Cargo.toml`, `rs/Cargo.lock` |
| JS | `@chanx-js/server` 2.2.1, `@chanx-js/layers` 2.1.1 | `js/package.json`, `js/pnpm-lock.yaml` |

Testing a new release means bumping the pin (`go get go.chanx.dev/v2@latest`, `cargo update`,
`pnpm update`) and running the suite.

```sh
docker compose up -d     # two Redis, on 6387 and 6388
./run.sh                 # every check for go, rs and js
./run.sh go              # one implementation
./run.sh --only diff rs  # one check: vectors, layers, diff or cross
```

`run.sh` builds the peers, runs each check, and ends with the failed ones. Server logs of a
failed run are kept, and their directory is printed.

| Variable | Default | Effect |
| --- | --- | --- |
| `CHANX_INTEROP_REDIS` | `redis://localhost:6387,redis://localhost:6388` | Redis shards every program uses |
| `CHANX_GO` | unset: the published modules | A chanx-go checkout to build against instead (through a temporary `go.work`), and to read Go's vectors from |
| `CHANX_RS` | unset: the crates.io release | A chanx-rs checkout to build against instead (through a cargo `patch`, on a copy of `rs/`), and to read Rust's vectors from |

Without them, Go's and Rust's committed vectors are read from the `main` branch on GitHub;
`uv run gen_vectors.py --check go=chanx-dev/chanx-go@v2.3.0` reads another ref.

The JS peers use the published `@chanx-js/*` packages in `js/package.json`. To test a
chanx-js checkout, build it (`pnpm build` there) and point the dependencies at it with
`pnpm --dir js link ../chanx-js/packages/server ../chanx-js/packages/layers` (undo with
`git checkout js/` and `pnpm install`).

## Layout

```
pyproject.toml, uv.lock  the Python reference: chanx, fast-channels, channels_redis
gen_vectors.py           records vectors/ from Python; --verify, --check go rs (from GitHub)
vectors/                 the recorded vectors (protocol/, layers/, layers/redis/, asyncapi/)
layers.py                the layer matrix
twin/app.py              the twin, on Python chanx: the specification for every port
twin/diff.py             the differential test
twin/known_differences.json  differences from Python accepted per implementation
twin/cross.py            the across-servers test
go/                      the Go twin and layerpeer (module github.com/chanx-dev/chanx-interop/go)
rs/                      the Rust twin and layerpeer (package chanx-interop-rs)
js/                      the JS twin and layerpeer (plain ESM on Node)
```

## Ports and peer contract

Adding an implementation means writing two programs and adding a line to `run.sh`.

**twin**: `twin/app.py` ported. `-addr :PORT` to listen on, `-redis URL,URL` for a Redis
pub/sub layer (in memory when empty), `-prefix` (default `chanxtwin`, so every twin shares
the same groups). It serves `/ws/chat/{room}`, `/ws/topics`, `/ws/topics/room/{room_name}`,
`POST /announce/{room}` and `POST /topic/{room}?seq=N`.

**layerpeer**: drives the Redis layer.

```
layerpeer -hosts a,b -prefix p -format msgpack|json -keys k1,k2 [-layer pubsub|queue]
layerpeer ... -mode recv -group g -n N        prints "READY <channel>", then one JSON line per message
layerpeer ... -mode send -group g -msg JSON   group_send
layerpeer ... -mode send -channel c -msg JSON send, prints "SENT"
```

JSON cannot tell `2` from `2.0`, so floats travel as `{"$f": 2.0}` both ways (bytes as
`{"$b": base64}`). A receive that times out prints `TIMEOUT` and exits 2. Only chanx-rs has
the queue layer (`run.sh` passes `--queue rs`). A JavaScript number cannot tell `2.0` from
`2`, so chanx-js reads and sends a whole float as an int; `--whole-floats js` accepts
exactly that and nothing else.

Ports used by `run.sh`: Python 8090, Go 8091-8092, Rust 8093-8094, JS 8095-8096.

## When something differs

- **A vector**: never edit an expected value by hand. Change the Python call in
  `gen_vectors.py`, run `uv run gen_vectors.py`, review the diff, then copy the file into
  the implementation (`LAYOUTS` in `gen_vectors.py` lists where each one keeps it).
- **A diff step**: fix the port first. A deliberate difference goes in
  `twin/known_differences.json` under the step and the implementation's name, with a
  `note` and the exact `frames` it sends; the test then asserts both sides' answers, so a
  change on either side is noticed. Recorded now:
  - go, rs, js: payloads are validated strictly, so the string `"3"` is not an int, where
    Pydantic's lax mode accepts it.
  - js: validation errors carry Zod's wording in `detail` (type, pointer and keyword match),
    and a successful authentication always sends `data: {"detail": "OK"}`, with no hook for
    the `null` the twin's authenticator sends.
- `twin/diff-report-NAME.json` holds every step's frames from the last run.
