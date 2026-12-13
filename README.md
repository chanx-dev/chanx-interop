# chanx-interop

Cross-implementation checks for [chanx](https://github.com/chanx-dev/chanx). Python chanx
is the reference; [chanx-go](https://github.com/chanx-dev/chanx-go), [chanx-rs](https://github.com/chanx-dev/chanx-rs) and [chanx-js](https://github.com/chanx-dev/chanx-js)
must match it on the wire and share a Redis channel layer with it and with each other.

| Check | What it proves | Defined in |
| --- | --- | --- |
| `vectors` | Pure functions and encodings (group names, topic patterns, pyhumps, the shard ring, msgpack, JSON, Fernet, the twin's AsyncAPI document) recorded from Python; each implementation's committed copies still match | `gen_vectors.py` |
| `layers` | Each Redis layer exchanges `send` / `group_send` with fast-channels and channels_redis both ways, and with every other implementation: msgpack and JSON, encrypted or not, key rotation, one or two shards | `layers.py` |
| `cases` | The same app ("the twin") on each implementation answers scripted clients frame for frame as the Python twin does | `cases/*.yaml` with `servers: 1` |
| `cross` | Twins of any two implementations (and two processes of one) on one Redis: group messages, channel events, topic broadcasts with `seq`, dedicated topic routes, unsubscribe | `cases/*.yaml` with `servers: 2` |

## Run

Needs `uv`, Docker, and the toolchain of each implementation you check (Go 1.25+,
Rust 1.88+, Node 22+ with pnpm). No sibling checkout is needed: every implementation is
built from its published release, pinned here.

| Implementation | Release | Pinned in |
| --- | --- | --- |
| Python (reference) | `chanx` 2.15.1+, fast-channels, channels_redis | `pyproject.toml`, `uv.lock` |
| Go | `go.chanx.dev/v2` 2.3.0, `layers/v2`, `layers/redis/v2` | `go/go.mod` |
| Rust | `chanx` 2.0.0, `chanx-axum`, `chanx-layers` (crates.io) | `rs/Cargo.toml`, `rs/Cargo.lock` |
| JS | `@chanx-js/server` 2.2.1, `@chanx-js/layers` 2.1.1 | `js/package.json`, `js/pnpm-lock.yaml` |

Testing a new release means bumping the pin (`go get go.chanx.dev/v2@latest`, `cargo update`,
`pnpm update`) and running the suite.

```sh
docker compose up -d                 # two Redis, on 6387 and 6388
uv run interop.py                    # every check for go, rs and js
uv run interop.py go                 # one implementation
uv run interop.py --only cases rs    # one check: vectors, layers, cases or cross
uv run interop.py --case chat js     # one case file
```

`interop.py` builds each implementation, runs the checks, and ends with the failed ones.
Every twin gets a free port; server logs of a failed run are kept, and their directory is
printed. Python plays every case too, so a change in Python chanx shows up as a stale
recording.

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

## Cases

A case is a YAML file of client steps. The steps are written by hand; what each client
receives (`expect`) is recorded from the Python twin:

```yaml
servers: 1                 # 2: servers A and B on one Redis, for every pair of implementations
quiet: 0.15                # seconds without a frame before a step counts as settled
steps:
  - a open: /ws/chat/lobby # client a connects (to A; add `on: B` for B)
  - a send: '{"action":"ping","ref":"1"}'   # a text frame, sent as is (invalid JSON too)
    expect:
      a:
        - {action: pong, payload: null, version: 1, ref: '1'}
  - b binary: "\x01\x02"   # a binary frame
  - post: /announce/lobby  # HTTP POST to A (or `on: B`)
    body: {text: deploy}
```

After each step every client is drained; `expect` lists the frames each one got (a closed
connection reads as `"<closed CODE>"`, a client that got nothing is left out). To add a
case or a step, write the steps and run

```sh
uv run interop.py --record           # plays every case against the Python twin, writes expect
git diff cases/                      # review what Python answered
```

Recording keeps comments and only rewrites `expect` blocks that changed.

## Adding an implementation

Write two programs in a new directory, a build script, and an entry in `impls.yaml`
(command lines, which Redis layers it has, where it keeps its vectors). `interop.py` picks
it up everywhere: the layer matrix, every case, and every cross pair.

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
the queue layer (`layers: [pubsub, queue]`). A JavaScript number cannot tell `2.0` from
`2`, so chanx-js reads and sends a whole float as an int; `whole_floats: false` accepts
exactly that and nothing else.

## Layout

```
impls.yaml               the implementations under test
interop.py               runs every check
cases.py                 plays and records cases
cases/                   the cases (chat, topics, topic_route, across_servers)
gen_vectors.py           records vectors/; --verify, --check go rs (from GitHub)
vectors/                 the recorded vectors (protocol/, layers/, layers/redis/, asyncapi/)
layers.py                the layer matrix
twin/app.py              the twin, on Python chanx: the specification for every port
go/, rs/, js/            each implementation's twin, layerpeer and build.sh
pyproject.toml, uv.lock  the Python reference: chanx, fast-channels, channels_redis
```

## When something differs

- **A vector**: never edit an expected value by hand. Change the Python call in
  `gen_vectors.py`, run `uv run gen_vectors.py`, review the diff, then copy the file into
  the implementation (`vectors:` in `impls.yaml` lists where each one keeps it).
- **A case step**: fix the port first. A deliberate difference goes under the step as
  `differs: {NAME: {note, expect}}`: a `note` saying why, and the exact frames it sends
  (`interop.py` prints them as YAML on a failure, ready to paste). It applies when NAME
  runs the server the step talks to; Python's `expect` is still checked, so a change on
  either side is noticed. `grep -A2 differs: cases/` lists them all.
