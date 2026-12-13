"""Play one scenario against the Python twin and another implementation's, and diff what each client receives.

    cd twin && uv run diff.py localhost:8090 go=localhost:8091

Every frame must be identical, except the steps known_differences.json records for that
implementation (by its NAME): there, both sides' exact answers are asserted instead.
Writes diff-report-NAME.json.
"""

import argparse
import asyncio
import json
import pathlib
import sys
import urllib.request
from typing import Any

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

QUIET = 0.15  # seconds without frames before a step counts as settled

# (client, action, argument). "open" connects, "send" writes a raw frame, "post" is HTTP.
SCENARIO: list[tuple[str, str, str]] = [
    # chat consumer
    ("a", "open", "/ws/chat/lobby"),
    ("b", "open", "/ws/chat/lobby"),
    ("c", "open", "/ws/chat/other"),
    ("a", "send", '{"action":"ping","ref":"1"}'),
    ("a", "send", '{"action":"ping"}'),
    ("a", "send", '{"action":"chat","payload":{"message":"hi"}}'),
    ("b", "send", '{"action":"report","ref":"r1","payload":{"reason":"spam"}}'),
    ("b", "send", '{"action":"report","ref":"r2","payload":{"reason":" "}}'),
    ("b", "send", '{"action":"nope","ref":"n1"}'),
    ("b", "send", '{"payload":1}'),
    ("b", "send", '{"action":5}'),
    ("b", "send", '{"action":"ping","ref":3}'),
    ("b", "send", '{"action":"ping","version":"x"}'),
    ("b", "send", '{"action":"ping","topic":5}'),
    ("b", "send", '{"action":"ping","seq":"a"}'),
    ("b", "send", '{"action":"ping","version":2,"ref":"v2"}'),
    ("b", "send", '{"action":"ping","payload":{"x":1}}'),
    ("b", "send", '{"action":"chat"}'),
    ("b", "send", '{"action":"chat","payload":{}}'),
    ("b", "send", '{"action":"chat","payload":{"message":1}}'),
    ("b", "send", '{"action":"chat","payload":"str"}'),
    ("b", "send", '{"action":"chat","payload":{"message":"x","extra":1},"foo":2}'),
    ("b", "send", "[1]"),
    ("b", "send", '"str"'),
    ("b", "send", "not json"),
    ("b", "send", ""),
    ("b", "binary", "\u0001\u0002"),
    ("b", "send", '{"action":true}'),
    ("b", "send", '{"action":null}'),
    ("b", "send", '{"action":"ping","version":"12","ref":"lax"}'),
    ("b", "send", '{"action":"ping","seq":1.5}'),
    ("c", "send", '{"action":"ping","topic":"room:x"}'),
    ("c", "send", '{"action":"subscribe","topic":"room:x","ref":"s"}'),
    ("-", "post", "/announce/lobby|{\"text\":\"deploy at 5\"}"),
    ("d", "open", "/ws/chat/lobby?token=bad"),
    # topic hub
    ("h", "open", "/ws/topics"),
    ("i", "open", "/ws/topics"),
    ("h", "send", '{"action":"ping","ref":"p1"}'),
    # one handler is still a union discriminated by action
    ("h", "send", "{}"),
    ("h", "send", '{"action":"nope","payload":1,"ref":"z"}'),
    ("h", "send", '{"action":"ping","version":null,"ref":"vn"}'),
    ("h", "send", '{"action":"subscribe","topic":"room:lobby","ref":"s1"}'),
    ("h", "send", '{"action":"subscribe","topic":"room:lobby","ref":"s2"}'),
    ("i", "send", '{"action":"subscribe","topic":"room:lobby"}'),
    ("h", "send", '{"action":"subscribe","topic":"room:secret","ref":"s3"}'),
    ("h", "send", '{"action":"subscribe","topic":"nope:1"}'),
    ("h", "send", '{"action":"subscribe","topic":"room:"}'),
    ("h", "send", '{"action":"subscribe","topic":"room:a:b"}'),
    ("h", "send", '{"action":"echo","topic":"room:lobby","ref":"e1","payload":{"body":"x"}}'),
    ("h", "send", '{"action":"echo","topic":"room:lobby","ref":"e2","seq":5,"payload":{"body":"x","author":"me"}}'),
    ("h", "send", '{"action":"post","topic":"room:lobby","payload":{"body":"hello","author":"h"}}'),
    ("h", "send", '{"action":"post","topic":"room:other","payload":{"body":"x"}}'),
    ("h", "send", '{"action":"nope","topic":"room:lobby","ref":"t1"}'),
    ("h", "send", '{"action":"ping","topic":"room:lobby"}'),
    ("h", "send", '{"action":"echo","topic":"room:lobby","payload":{}}'),
    ("h", "send", '{"action":"echo","topic":"room:lobby","ref":"lx","payload":{"body":"x","likes":"3"}}'),
    ("h", "send", '{"action":"echo","topic":"room:lobby","ref":"fl","payload":{"body":"x","likes":2.0}}'),
    ("h", "send", '{"action":"echo","topic":"room:lobby","ref":"bad","payload":{"body":"x","likes":"many"}}'),
    ("-", "post", "/topic/lobby?seq=7|{\"body\":\"from http\"}"),
    ("-", "post", "/topic/lobby|{\"body\":\"no seq\"}"),
    ("h", "send", '{"action":"unsubscribe","topic":"room:lobby","ref":"u1"}'),
    ("h", "send", '{"action":"unsubscribe","topic":"room:lobby","ref":"u2"}'),
    ("h", "send", '{"action":"post","topic":"room:lobby","payload":{"body":"x"}}'),
    # dedicated topic route
    ("r", "open", "/ws/topics/room/lobby"),
    ("r", "send", '{"action":"echo","ref":"re1","payload":{"body":"plain"}}'),
    ("r", "send", '{"action":"subscribe"}'),
    ("r", "send", '{"action":"ping"}'),
    ("-", "post", "/topic/lobby|{\"body\":\"to route\"}"),
    ("s", "open", "/ws/topics/room/secret"),
    ("s", "send", '{"action":"echo","payload":{"body":"x"}}'),
]


class Run:
    def __init__(self, base: str) -> None:
        self.base = base
        self.clients: dict[str, ClientConnection] = {}
        self.closed: set[str] = set()

    async def drain(self) -> dict[str, list[Any]]:
        got: dict[str, list[Any]] = {}
        quiet = False
        while not quiet:
            quiet = True
            for name, ws in self.clients.items():
                if name in self.closed:
                    continue
                try:
                    raw = await asyncio.wait_for(ws.recv(), QUIET)
                except TimeoutError:
                    continue
                except ConnectionClosed as e:
                    self.closed.add(name)
                    code = e.rcvd.code if e.rcvd else None
                    got.setdefault(name, []).append(f"<closed {code}>")
                    quiet = False
                    continue
                got.setdefault(name, []).append(json.loads(raw))
                quiet = False
        return got

    async def step(self, who: str, action: str, arg: str) -> dict[str, list[Any]]:
        if action == "open":
            self.clients[who] = await connect("ws://" + self.base + arg)
        elif action == "send":
            await self.clients[who].send(arg)
        elif action == "binary":
            await self.clients[who].send(arg.encode())
        elif action == "post":
            path, body = arg.split("|", 1)
            req = urllib.request.Request(
                "http://" + self.base + path, data=body.encode(), method="POST",
                headers={"Content-Type": "application/json"},
            )
            await asyncio.to_thread(urllib.request.urlopen, req)
        return await self.drain()


DECODER_ERROR = "Invalid JSON: <decoder error>"
KNOWN: dict[str, dict[str, Any]] = json.loads(
    (pathlib.Path(__file__).parent / "known_differences.json").read_text()
)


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


def canon(frames: dict[str, list[Any]]) -> str:
    return json.dumps(normalize(frames), sort_keys=True)


async def main(py: str, name: str, other: str) -> int:
    runs = Run(py), Run(other)
    differences = known = 0
    report: list[dict[str, Any]] = []
    for who, action, arg in SCENARIO:
        py_got, other_got = [await r.step(who, action, arg) for r in runs]
        step = f"{who} {action} {arg}"
        same = canon(py_got) == canon(other_got)
        entry = KNOWN.get(step, {})
        expected = entry.get(name)
        if expected is not None:
            # A recorded difference: both sides must give exactly the recorded answers.
            same = canon(py_got) == canon(entry["python"]) and canon(other_got) == canon(expected["frames"])
            known += same
        differences += not same
        report.append({"step": step, "same": same, "python": py_got, name: other_got})
        mark = "  " if same else "!!"
        mark = "~~" if same and expected is not None else mark
        print(f"{mark} {who} {action} {arg}")
        if not same:
            print(f"     python: {json.dumps(py_got, sort_keys=True)}")
            print(f"     {name + ':':7} {json.dumps(other_got, sort_keys=True)}")
    with open(f"diff-report-{name}.json", "w") as f:
        json.dump(report, f, indent=2, sort_keys=True)
    print(
        f"\n{len(SCENARIO) - differences - known}/{len(SCENARIO)} steps identical,"
        f" {known} known differences as recorded, {differences} unexpected"
    )
    return 1 if differences else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("python", metavar="PY_ADDR", help="the Python twin, host:port")
    parser.add_argument("other", metavar="NAME=ADDR", help="the twin under test, e.g. go=localhost:8091")
    args = parser.parse_args()
    name, _, addr = args.other.partition("=")
    if not addr:
        parser.error("expected NAME=ADDR")
    sys.exit(asyncio.run(main(args.python, name, addr)))
