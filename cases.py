"""Cases: YAML files of steps, played against twin servers, with what Python answered.

Server cases (cases/server/*.yaml) drive raw WebSocket frames at the twins:

    servers: 1            # 2: two servers on one Redis layer, named A and B
    quiet: 0.15           # seconds without a frame before a step counts as settled
    steps:
      - a open: /ws/chat/lobby          # client a connects (to server A; `on: B` for B)
      - a send: '{"action":"ping"}'     # a text frame, sent as is
      - a binary: "\\x01\\x02"          # a binary frame
      - post: /announce/lobby           # HTTP POST to server A (or `on: B`)
        body: {text: deploy}
        expect:                         # what every client receives, frame by frame
          a:
            - {action: announcement, payload: {text: deploy}}
        differs:                        # an implementation that deliberately answers otherwise
          js:
            note: why
            expect: {...}

Client cases (cases/client/*.yaml) drive each implementation's client library through
its driver (twin/client.py documents the operations):

    steps:
      - a connect: /ws/topics
      - a request: {action: ping}             # {action, payload?, topic?}
        expect: {reply: {action: pong, payload: null}}
      - a subscribe: room:lobby
      - a send: {action: post, topic: room:lobby, payload: {body: hi}}
      - a receive:                            # what the client handed the application
        expect:
          frames:
            - {action: room_event, payload: {...}, topic: room:lobby}
      - a closed:                             # the close code, once the server closes
        differs:
          client:js: {note: why, expect: ...} # when js is the client
          server:go: {note: why, expect: ...} # when go is the server

`expect` is recorded from Python (`interop.py --record`), never written by hand; a step
without it is not recorded yet.
"""

from __future__ import annotations

import asyncio
import io
import json
import pathlib
import urllib.request
from dataclasses import dataclass
from typing import Any

from ruamel.yaml import YAML
from ruamel.yaml.comments import CommentedMap, CommentedSeq
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

CASES = pathlib.Path(__file__).resolve().parent / "cases"
KINDS = ("server", "client")
VERBS = {
    "server": ("open", "send", "binary"),
    "client": ("connect", "send", "request", "subscribe", "unsubscribe", "receive", "closed"),
}
SERVERS = "AB"
DRIVER_TIMEOUT = 20.0

Frames = dict[str, list[Any]]


def yaml() -> YAML:
    y = YAML()
    y.preserve_quotes = True
    y.width = 4096
    y.indent(mapping=2, sequence=4, offset=2)
    return y


@dataclass
class Step:
    client: str  # "-" for HTTP
    verb: str
    arg: Any
    server: int
    body: Any
    raw: CommentedMap

    @property
    def label(self) -> str:
        on = f" on {SERVERS[self.server]}" if self.server else ""
        arg = self.arg if isinstance(self.arg, str) or self.arg is None else json.dumps(self.arg, separators=(",", ":"))
        if self.verb == "post":
            return f"post {arg} {json.dumps(self.body, separators=(',', ':'))}{on}"
        return f"{self.client} {self.verb}" + (f" {arg}" if arg is not None else "") + (on if self.verb == "open" else "")

    def expected(self, keys: list[str]) -> tuple[Any, str | None, bool]:
        """What this step must produce, why if not Python's, and whether it was recorded.

        `keys` name the implementations taking part, as `differs` spells them."""
        differs = self.raw.get("differs") or {}
        hits = [key for key in keys if key in differs]
        if len(hits) > 1:
            raise ValueError(f"{self.label}: both {' and '.join(hits)} differ; record which applies")
        if hits:
            entry = differs[hits[0]]
            return plain(entry["expect"]), f"{hits[0]}: {entry['note']}", True
        if "expect" not in self.raw:
            return None, None, False
        return plain(self.raw["expect"]), None, True


def parse_step(raw: CommentedMap, kind: str) -> Step:
    server = SERVERS.index(raw.get("on", "A"))
    for key, value in raw.items():
        if key == "post":
            return Step("-", "post", str(value), server, plain(raw.get("body")), raw)
        parts = str(key).split()
        if len(parts) == 2 and parts[1] in VERBS[kind]:
            arg = str(value) if kind == "server" else plain(value)
            return Step(parts[0], parts[1], arg, server, None, raw)
    raise ValueError(f"a {kind} step needs `CLIENT {'|'.join(VERBS[kind])}` or `post`: {dict(raw)}")


@dataclass
class Case:
    path: pathlib.Path
    doc: CommentedMap

    @classmethod
    def load(cls, path: pathlib.Path) -> Case:
        return cls(path, yaml().load(path.read_text()))

    @property
    def kind(self) -> str:
        return self.path.parent.name

    @property
    def name(self) -> str:
        return f"{self.kind}/{self.path.stem}"

    @property
    def servers(self) -> int:
        return int(self.doc.get("servers", 1))

    @property
    def quiet(self) -> float:
        return float(self.doc.get("quiet", 0.15 if self.kind == "server" else 0.2))

    @property
    def steps(self) -> list[Step]:
        steps, server_of = [], {}
        for raw in self.doc["steps"]:
            step = parse_step(raw, self.kind)
            if step.verb in ("open", "connect"):
                server_of[step.client] = step.server
            elif step.verb != "post":
                if "on" in raw:
                    raise ValueError(f"{step.label}: `on` belongs on the step that opens {step.client}")
                step.server = server_of[step.client]
            steps.append(step)
        return steps

    def record(self, results: list[Any]) -> int:
        """Store Python's answers as each step's `expect`; returns how many changed."""
        changed = 0
        for step, got in zip(self.steps, results, strict=True):
            if got is None:  # an HTTP post in a client case: nothing to record
                continue
            if "expect" in step.raw and canon(plain(step.raw["expect"])) == canon(got):
                continue
            changed += 1
            comment = take_tail_comment(step.raw)
            if "expect" in step.raw:
                step.raw["expect"] = node(got)
            else:
                # Before `differs`, after everything else.
                at = list(step.raw).index("differs") if "differs" in step.raw else len(step.raw)
                step.raw.insert(at, "expect", node(got))
            put_tail_comment(step.raw, comment)
        if changed:
            with self.path.open("w") as f:
                yaml().dump(self.doc, f)
        return changed


def node(result: Any) -> Any:
    """A result as a case file holds it: frames one per line, anything else on one line."""
    if isinstance(result, dict) and result and all(isinstance(v, list) for v in result.values()):
        return CommentedMap((key, flow_list(frames)) for key, frames in sorted(result.items()))
    return flow(result)


def tail(node: Any) -> tuple[Any, Any] | None:
    """The block container and key of the last line of `node` (where ruamel keeps the
    comment lines that follow it)."""
    where = None
    while isinstance(node, (CommentedMap, CommentedSeq)) and len(node) and not node.fa.flow_style():
        key = list(node)[-1] if isinstance(node, CommentedMap) else len(node) - 1
        where, node = (node, key), node[key]
    return where


def take_tail_comment(node: Any) -> Any:
    """Detach the comment lines following a step, which belong before the next one."""
    where = tail(node)
    if not where:
        return None
    entry = where[0].ca.items.pop(where[1], None)
    return next((t for t in entry or [] if t is not None and not isinstance(t, list)), None)


def put_tail_comment(node: Any, token: Any) -> None:
    where = tail(node)
    if token is None or not where:
        return
    container, key = where
    container.ca.items[key] = [None, None, token, None] if isinstance(container, CommentedMap) else [token, None]


def load_all(kind: str, names: list[str] | None = None) -> list[Case]:
    cases = [Case.load(p) for p in sorted((CASES / kind).glob("*.yaml"))]
    if names:
        cases = [c for c in cases if c.name in names or c.path.stem in names]
    return cases


def plain(v: Any) -> Any:
    """ruamel's commented containers and scalars as plain JSON values."""
    return json.loads(json.dumps(v))


def flow(v: Any) -> Any:
    if isinstance(v, dict):
        m = CommentedMap((k, flow(x)) for k, x in v.items())
        m.fa.set_flow_style()
        return m
    if isinstance(v, list):
        s = CommentedSeq(flow(x) for x in v)
        s.fa.set_flow_style()
        return s
    return v


def flow_list(frames: list[Any]) -> CommentedSeq:
    """One frame per line."""
    return CommentedSeq(flow(f) for f in frames)


# --- comparing ------------------------------------------------------------------

DECODER_ERROR = "Invalid JSON: <decoder error>"


def normalize(v: Any, whole_floats: bool = True) -> Any:
    """The JSON decoder's own message cannot match across languages; keep the prefix.
    Without `whole_floats` (a JavaScript side), 2.0 reads as 2."""
    if isinstance(v, dict):
        if v.get("type") == "json_invalid" and v.get("msg", "").startswith("Invalid JSON: ") and "binary" not in v["msg"]:
            return {**v, "msg": DECODER_ERROR}
        if v.get("type") == "https://chanx.dev/errors/invalid-json" and "binary" not in v.get("detail", ""):
            return {**v, "detail": DECODER_ERROR}
        return {k: normalize(x, whole_floats) for k, x in v.items()}
    if isinstance(v, list):
        return [normalize(x, whole_floats) for x in v]
    if isinstance(v, float) and not whole_floats and v.is_integer():
        return int(v)
    return v


def canon(result: Any, whole_floats: bool = True) -> str:
    result = normalize(result, whole_floats)
    if isinstance(result, dict) and isinstance(result.get("frames"), list):
        # A client keeps each topic's frames in order, not the order across topics.
        result = {**result, "frames": sorted(result["frames"], key=lambda f: str(f.get("topic", "")))}
    return json.dumps(result, sort_keys=True)


@dataclass
class Outcome:
    step: Step
    got: Any
    want: Any
    note: str | None
    recorded: bool
    whole_floats: bool = True

    @property
    def ok(self) -> bool:
        return self.recorded and canon(self.got, self.whole_floats) == canon(self.want, self.whole_floats)


def judge_server(case: Case, impls: list[str], results: list[Frames]) -> list[Outcome]:
    """Servers A, B run `impls`; a difference applies when its implementation runs the
    server a step talks to."""
    return [Outcome(step, got, *step.expected([impls[step.server]])) for step, got in zip(case.steps, results, strict=True)]


def judge_client(case: Case, client: str, server: str, results: list[Any], whole_floats: bool) -> list[Outcome]:
    outcomes = []
    for step, got in zip(case.steps, results, strict=True):
        if got is None:
            continue
        outcomes.append(Outcome(step, got, *step.expected([f"client:{client}", f"server:{server}"]), whole_floats))
    return outcomes


def show(result: Any, recorded: bool = True) -> str:
    """A result as the YAML a case file holds, to read or paste."""
    if not recorded:
        return "(not recorded: run `uv run interop.py --record`)"
    out = io.StringIO()
    yaml().dump(node(result), out)
    return out.getvalue().rstrip()


# --- playing server cases --------------------------------------------------------


async def post(base: str, path: str, body: Any) -> None:
    req = urllib.request.Request(
        f"http://{base}{path}", data=json.dumps(body).encode(), method="POST",
        headers={"Content-Type": "application/json"},
    )
    await asyncio.to_thread(urllib.request.urlopen, req, timeout=10)


class Play:
    """Raw WebSocket clients of one run of a server case, against `bases` (servers A, B)."""

    def __init__(self, case: Case, bases: list[str]) -> None:
        self.case = case
        self.bases = bases
        self.clients: dict[str, ClientConnection] = {}
        self.closed: set[str] = set()

    async def drain(self) -> Frames:
        """Every frame each client receives until none arrives for `quiet` seconds."""
        got: Frames = {}
        pending: dict[str, asyncio.Task[Any]] = {}
        try:
            while True:
                for name, ws in self.clients.items():
                    if name not in self.closed and name not in pending:
                        pending[name] = asyncio.ensure_future(ws.recv())
                if not pending:
                    break
                done, _ = await asyncio.wait(pending.values(), timeout=self.case.quiet, return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    break
                for name, task in list(pending.items()):
                    if task not in done:
                        continue
                    del pending[name]
                    try:
                        got.setdefault(name, []).append(json.loads(task.result()))
                    except ConnectionClosed as e:
                        self.closed.add(name)
                        got.setdefault(name, []).append(f"<closed {e.rcvd.code if e.rcvd else None}>")
        finally:
            for task in pending.values():
                task.cancel()
            await asyncio.gather(*pending.values(), return_exceptions=True)
        return got

    async def step(self, step: Step) -> Frames:
        base = self.bases[step.server]
        if step.verb == "open":
            self.clients[step.client] = await connect(f"ws://{base}{step.arg}")
        elif step.verb == "send":
            await self.clients[step.client].send(step.arg)
        elif step.verb == "binary":
            await self.clients[step.client].send(step.arg.encode())
        elif step.verb == "post":
            await post(base, step.arg, step.body)
        return await self.drain()

    async def close(self) -> None:
        for ws in self.clients.values():
            await ws.close()


async def play(case: Case, bases: list[str]) -> list[Frames]:
    run = Play(case, bases)
    try:
        return [await run.step(step) for step in case.steps]
    finally:
        await run.close()


# --- playing client cases --------------------------------------------------------


class Driver:
    """One client driver process: a command line in, a result line out."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc

    @classmethod
    async def start(cls, argv: list[str], cwd: pathlib.Path) -> Driver:
        proc = await asyncio.create_subprocess_exec(
            *argv, cwd=cwd, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE
        )
        return cls(proc)

    async def call(self, **command: Any) -> Any:
        assert self.proc.stdin and self.proc.stdout
        if self.proc.returncode is not None:
            return {"failed": f"the driver exited with {self.proc.returncode}"}
        self.proc.stdin.write((json.dumps(command) + "\n").encode())
        await self.proc.stdin.drain()
        try:
            line = await asyncio.wait_for(self.proc.stdout.readline(), DRIVER_TIMEOUT)
        except TimeoutError:
            return {"failed": f"no answer to {command['op']} within {DRIVER_TIMEOUT}s"}
        if not line:
            return {"failed": f"the driver exited during {command['op']}"}
        return json.loads(line)

    async def stop(self) -> None:
        if self.proc.returncode is None:
            await self.call(op="close")
            try:
                await asyncio.wait_for(self.proc.wait(), 5)
            except TimeoutError:
                self.proc.kill()
                await self.proc.wait()


async def play_client(case: Case, base: str, argv: list[str], cwd: pathlib.Path) -> list[Any]:
    """Run a client case with every client on the driver `argv`, against the server `base`.
    A post gives None (nothing to compare)."""
    drivers: dict[str, Driver] = {}
    results: list[Any] = []
    try:
        for step in case.steps:
            if step.verb == "post":
                await post(base, step.arg, step.body)
                results.append(None)
                continue
            if step.client not in drivers:
                drivers[step.client] = await Driver.start(argv, cwd)
            driver = drivers[step.client]
            arg = step.arg
            if step.verb == "connect":
                result = await driver.call(op="connect", url=f"ws://{base}{arg}")
            elif step.verb in ("send", "request"):
                result = await driver.call(op=step.verb, **arg)
            elif step.verb in ("subscribe", "unsubscribe"):
                result = await driver.call(op=step.verb, topic=arg)
            elif step.verb == "receive":
                result = await driver.call(op="receive", quiet=arg or case.quiet)
            else:  # closed
                result = await driver.call(op="closed", timeout=arg or 2)
            results.append(result)
    finally:
        await asyncio.gather(*(d.stop() for d in drivers.values()))
    return results
