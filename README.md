# chanx-interop

Cross-implementation checks for [chanx](https://github.com/chanx-dev/chanx). Python chanx
is the reference; [chanx-go](https://github.com/chanx-dev/chanx-go), [chanx-rs](https://github.com/chanx-dev/chanx-rs) and [chanx-js](https://github.com/chanx-dev/chanx-js)
must match it on the wire and share a Redis channel layer with it and with each other.

| Check | What it proves | Defined in |
| --- | --- | --- |
| `vectors` | Pure functions and encodings (group names, topic patterns, pyhumps, the shard ring, msgpack, JSON, Fernet, the twin's AsyncAPI document) recorded from Python; each implementation's committed copies still match | `gen_vectors.py` |
| `layers` | Each Redis layer exchanges `send` / `group_send` with fast-channels and channels_redis both ways, and with every other implementation: msgpack and JSON, encrypted or not, key rotation, one or two shards | `layers.py` |
| `server` | The same app ("the twin") on each implementation answers scripted raw frames frame for frame as the Python twin does | `cases/server/*.yaml` with `servers: 1` |
| `cross` | Twins of any two implementations (and two processes of one) on one Redis: group messages, channel events, topic broadcasts with `seq`, dedicated topic routes, unsubscribe | `cases/server/*.yaml` with `servers: 2` |
| `client` | Each implementation's client library, against each twin: requests and their errors, topics, broadcasts, close codes, as the Python client sees them on the Python twin | `cases/client/*.yaml` |

## Run

Needs `uv`, Docker, and the toolchain of each implementation you check (Go 1.25+,
Rust 1.88+, Node 22+ with pnpm). No sibling checkout is needed: every implementation is
built from its published release, pinned here.

| Implementation | Release | Pinned in |
| --- | --- | --- |
| Python (reference) | `chanx` 201.0.0+, fast-channels, channels_redis | `pyproject.toml`, `uv.lock` |
| Go | `go.chanx.dev/v201` 201.0.0 (with `client`), `layers/v201`, `layers/redis/v201` | `go/go.mod` |
| Rust | `chanx` 201.0.0, `chanx-axum`, `chanx-client`, `chanx-layers` (crates.io) | `rs/Cargo.toml`, `rs/Cargo.lock` |
| JS | `@chanx-js/server`, `@chanx-js/client` and `@chanx-js/layers` 201.0.0 | `js/package.json`, `js/pnpm-lock.yaml` |

Testing a new release means bumping the pin (`go get go.chanx.dev/v201@latest`, `cargo update`,
`pnpm update`) and running the suite.

```sh
docker compose up -d                 # two Redis, on 6387 and 6388
uv run interop.py                    # every check for go, rs and js
uv run interop.py go                 # one implementation
uv run interop.py --only client rs   # one check: vectors, layers, server, cross or client
uv run interop.py --case chat js     # one case name (cases/server/chat.yaml, cases/client/chat.yaml)
```

`interop.py` builds each implementation, runs the checks, and ends with the failed ones.
Every twin gets a free port; server logs of a failed run are kept, and their directory is
printed. Python takes part in every check too, so a change in Python chanx shows up as a
stale recording.

| Variable | Default | Effect |
| --- | --- | --- |
| `CHANX_INTEROP_REDIS` | `redis://localhost:6387,redis://localhost:6388` | Redis shards every program uses |
| `CHANX_GO` | unset: the published modules | A chanx-go checkout to build against instead (through a temporary `go.work`), and to read Go's vectors from |
| `CHANX_RS` | unset: the crates.io release | A chanx-rs checkout to build against instead (through a cargo `patch`, on a copy of `rs/`), and to read Rust's vectors from |

Without them, Go's and Rust's committed vectors are read from the `main` branch on GitHub;
`uv run gen_vectors.py --check go=chanx-dev/chanx-go@v201.0.0` reads another ref.

The JS peers use the published `@chanx-js/*` packages in `js/package.json`. To test a
chanx-js checkout, build it (`pnpm build` there) and point the dependencies at it with
`pnpm --dir js link ../chanx-js/packages/server ../chanx-js/packages/layers` (undo with
`git checkout js/` and `pnpm install`).

## Cases

A case is a YAML file of steps. The steps are written by hand; what comes back (`expect`)
is recorded from Python.

**Server cases** (`cases/server/`) send raw frames, so they can send anything, invalid
frames included, and record every frame each connection receives:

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
connection reads as `"<closed CODE>"`, a client that got nothing is left out).

**Client cases** (`cases/client/`) go through each implementation's client library, by
way of its driver, and record what the library hands the application. Every client runs
against every twin; the expectations come from the Python client on the Python twin.

```yaml
steps:
  - a connect: /ws/topics
  - a request: {action: ping}              # {action, payload?, topic?}: the reply, or the error's payload
    expect: {reply: {action: pong, payload: null}}
  - a subscribe: room:lobby                # also unsubscribe
  - a send: {action: post, topic: room:lobby, payload: {body: hi}}
  - post: /topic/lobby?seq=7
    body: {body: from http}
  - a receive:                             # frames handed to the application since the last receive
    expect:
      frames:
        - {action: room_event, payload: {body: from http, author: anonymous, likes: 0}, topic: room:lobby, seq: 7}
  - a closed:                              # the close code, once the server closes
```

Refs and `version` are left out: each library makes its own refs, and the application
never sees them. Frames of different topics may come in any order; within a topic they
must keep theirs.

To add a case or a step, write the steps and run

```sh
uv run interop.py --record           # plays every case against the Python twin, writes expect
git diff cases/                      # review what Python answered
```

Recording keeps comments and only rewrites `expect` blocks that changed.

## Adding an implementation

Write three programs in a new directory, a build script, and an entry in `impls.yaml`
(command lines, which Redis layers it has, where it keeps its vectors). `interop.py` picks
it up everywhere: the layer matrix, every server case, every cross pair, and both sides of
the client matrix.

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

**client**: a driver on the implementation's client library, one connection, one JSON
command per line on stdin and one result line on stdout. `twin/client.py` documents the
commands (`connect`, `send`, `request`, `subscribe`, `unsubscribe`, `receive`, `closed`,
`close`); `go/cmd/client`, `rs/src/bin/client.rs` and `js/client.js` speak the same lines.
Python's driver uses the base classes chanx ships for generated clients
(`chanx.client_generator.base`); the Go client sends only declared message types, so its
driver declares the twin's actions.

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
cases/server/            raw-frame cases (chat, topics, topic_route, across_servers)
cases/client/            client-library cases (auth, chat, topics)
gen_vectors.py           records vectors/; --verify, --check go rs (from GitHub)
vectors/                 the recorded vectors (protocol/, layers/, layers/redis/, asyncapi/)
layers.py                the layer matrix
twin/app.py              the twin, on Python chanx: the specification for every port
twin/client.py           the Python client driver
go/, rs/, js/            each implementation's twin, layerpeer, client driver and build.sh
pyproject.toml, uv.lock  the Python reference: chanx, fast-channels, channels_redis
```

## When something differs

- **A vector**: never edit an expected value by hand. Change the Python call in
  `gen_vectors.py`, run `uv run gen_vectors.py`, review the diff, then copy the file into
  the implementation (`vectors:` in `impls.yaml` lists where each one keeps it).
- **A case step**: fix the port first. A deliberate difference goes under the step as
  `differs: {KEY: {note, expect}}`: a `note` saying why, and the exact result
  (`interop.py` prints it as YAML on a failure, ready to paste). Python's `expect` is
  still checked, so a change on either side is noticed. `grep -A2 differs: -r cases/`
  lists them all.
  - In a server case, KEY is the implementation's name, and the difference applies when
    it runs the server the step talks to.
  - In a client case, KEY is `client:NAME` (that client library, on any server) or
    `server:NAME` (that twin, with any client).
