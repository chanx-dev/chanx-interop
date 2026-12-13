"""Scenario cases: YAML files of client steps, played against twin servers.

A case file (cases/*.yaml):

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

`expect` is recorded from the Python twin (`interop.py record`), never written by hand;
a step without it is not recorded yet. A closed connection reads as "<closed CODE>".
"""

from __future__ import annotations

import asyncio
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
VERBS = ("open", "send", "binary")
SERVERS = "AB"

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
    verb: str  # open, send, binary, post
    arg: str
    server: int
    body: Any
    raw: CommentedMap

    @property
    def label(self) -> str:
        on = f" on {SERVERS[self.server]}" if self.server else ""
        if self.verb == "post":
            return f"post {self.arg} {json.dumps(self.body, separators=(',', ':'))}{on}"
        return f"{self.client} {self.verb} {self.arg}" + (on if self.verb == "open" else "")

    def expected(self, impls: list[str]) -> tuple[Frames | None, str | None]:
        """What this step must produce when servers A, B run `impls`, and why if not Python's.

        A recorded difference applies when its implementation runs the server this step
        talks to: the one it posts to, or the one its client is connected to."""
        name = impls[self.server]
        differs = self.raw.get("differs") or {}
        if name in differs:
            entry = differs[name]
            return plain(entry["expect"]), f"{name}: {entry['note']}"
        if "expect" not in self.raw:
            return None, None
        return plain(self.raw["expect"]), None


def parse_step(raw: CommentedMap) -> Step:
    server = SERVERS.index(raw.get("on", "A"))
    for key, value in raw.items():
        if key == "post":
            return Step("-", "post", str(value), server, plain(raw.get("body")), raw)
        parts = str(key).split()
        if len(parts) == 2 and parts[1] in VERBS:
            return Step(parts[0], parts[1], str(value), server, None, raw)
    raise ValueError(f"a step needs `CLIENT open|send|binary` or `post`: {dict(raw)}")


@dataclass
class Case:
    path: pathlib.Path
    doc: CommentedMap

    @classmethod
    def load(cls, path: pathlib.Path) -> Case:
        return cls(path, yaml().load(path.read_text()))

    @property
    def name(self) -> str:
        return self.path.stem

    @property
    def servers(self) -> int:
        return int(self.doc.get("servers", 1))

    @property
    def quiet(self) -> float:
        return float(self.doc.get("quiet", 0.15))

    @property
    def steps(self) -> list[Step]:
        steps, server_of = [], {}
        for raw in self.doc["steps"]:
            step = parse_step(raw)
            if step.verb == "open":
                server_of[step.client] = step.server
            elif step.verb != "post":
                if "on" in raw:
                    raise ValueError(f"{step.label}: `on` belongs on the step that opens {step.client}")
                step.server = server_of[step.client]
            steps.append(step)
        return steps

    def record(self, results: list[Frames]) -> int:
        """Store Python's answers as each step's `expect`; returns how many changed."""
        changed = 0
        for step, got in zip(self.steps, results, strict=True):
            if "expect" not in step.raw or canon(plain(step.raw["expect"])) != canon(got):
                changed += 1
                comment = take_tail_comment(step.raw)
                expect = CommentedMap((client, flow_list(frames)) for client, frames in sorted(got.items()))
                if not expect:
                    expect.fa.set_flow_style()
                if "expect" in step.raw:
                    step.raw["expect"] = expect
                else:
                    # Before `differs`, after everything else.
                    at = list(step.raw).index("differs") if "differs" in step.raw else len(step.raw)
                    step.raw.insert(at, "expect", expect)
                put_tail_comment(step.raw, comment)
        if changed:
            with self.path.open("w") as f:
                yaml().dump(self.doc, f)
        return changed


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


def load_all(names: list[str] | None = None) -> list[Case]:
    cases = [Case.load(p) for p in sorted(CASES.glob("*.yaml"))]
    if names:
        unknown = set(names) - {c.name for c in cases}
        if unknown:
            raise SystemExit(f"no such case: {', '.join(sorted(unknown))}")
        cases = [c for c in cases if c.name in names]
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


DECODER_ERROR = "Invalid JSON: <decoder error>"


def normalize(v: Any) -> Any:
    """The JSON decoder's own message cannot match across languages; keep the prefix."""
    if isinstance(v, dict):
        if v.get("type") == "json_invalid" and v.get("msg", "").startswith("Invalid JSON: ") and "binary" not in v["msg"]:
            return {**v, "msg": DECODER_ERROR}
        if v.get("type") == "https://chanx.dev/errors/invalid-json" and "binary" not in v.get("detail", ""):
            return {**v, "detail": DECODER_ERROR}
        return {k: normalize(x) for k, x in v.items()}
    if isinstance(v, list):
        return [normalize(x) for x in v]
    return v


def canon(frames: Frames) -> str:
    return json.dumps(normalize(frames), sort_keys=True)


class Play:
    """Clients of one run of a case, against `bases` (host:port of servers A, B)."""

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
            req = urllib.request.Request(
                f"http://{base}{step.arg}", data=json.dumps(step.body).encode(), method="POST",
                headers={"Content-Type": "application/json"},
            )
            await asyncio.to_thread(urllib.request.urlopen, req, timeout=10)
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


@dataclass
class Outcome:
    step: Step
    got: Frames
    want: Frames | None
    note: str | None

    @property
    def ok(self) -> bool:
        return self.want is not None and canon(self.got) == canon(self.want)


def judge(case: Case, impls: list[str], results: list[Frames]) -> list[Outcome]:
    return [Outcome(step, got, *step.expected(impls)) for step, got in zip(case.steps, results, strict=True)]


def show(frames: Frames | None) -> str:
    """Frames as the YAML a case file holds, to read or paste."""
    if frames is None:
        return "(not recorded: run `uv run interop.py record`)"
    import io

    out = io.StringIO()
    y = yaml()
    expect = CommentedMap((client, flow_list(fs)) for client, fs in sorted(frames.items()))
    if not expect:
        return "{}"
    y.dump(expect, out)
    return out.getvalue().rstrip()
