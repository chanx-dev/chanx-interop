"""Two twin servers share one Redis layer: clients on each must see the other's traffic.

    cd twin && uv run cross.py python=localhost:8090 go=localhost:8091

Any two implementations (or two processes of one) whose twins run on the same Redis
hosts and prefix.
"""

import asyncio
import json
import sys
import urllib.request
from typing import Any

from websockets.asyncio.client import ClientConnection, connect

QUIET = 0.3


async def open_ws(base: str, path: str) -> ClientConnection:
    return await connect(f"ws://{base}{path}")


async def drain(ws: ClientConnection) -> list[Any]:
    frames = []
    while True:
        try:
            frames.append(json.loads(await asyncio.wait_for(ws.recv(), QUIET)))
        except TimeoutError:
            return frames


async def post(base: str, path: str, body: dict[str, Any]) -> None:
    req = urllib.request.Request(
        f"http://{base}{path}", data=json.dumps(body).encode(), method="POST",
        headers={"Content-Type": "application/json"},
    )
    await asyncio.to_thread(urllib.request.urlopen, req)


def room_event(body: str, author: str = "anonymous", likes: int = 0, seq: int | None = None) -> dict[str, Any]:
    frame: dict[str, Any] = {
        "version": 1, "topic": "room:lobby", "action": "room_event",
        "payload": {"body": body, "author": author, "likes": likes},
    }
    if seq is not None:
        frame["seq"] = seq
    return frame


failures = 0


def check(label: str, got: dict[str, list[Any]], want: dict[str, list[Any]]) -> None:
    global failures
    ok = got == want
    failures += not ok
    print(("ok  " if ok else "FAIL") + "  " + label)
    if not ok:
        for name in sorted(set(got) | set(want)):
            if got.get(name) != want.get(name):
                print(f"        {name}: got  {json.dumps(got.get(name))}")
                print(f"        {name}: want {json.dumps(want.get(name))}")


async def main(a: str, a_addr: str, b: str, b_addr: str) -> int:
    if a == b:
        a, b = f"{a}#1", f"{b}#2"
    chat = {"action": "chat_notification", "payload": {"room": "lobby", "message": ""}}

    def note(text: str) -> dict[str, Any]:
        return {**chat, "payload": {**chat["payload"], "message": text}}

    # chat: groups and events across servers
    ac, bc = await open_ws(a_addr, "/ws/chat/lobby"), await open_ws(b_addr, "/ws/chat/lobby")
    await drain(ac), await drain(bc)

    await ac.send(json.dumps({"action": "chat", "payload": {"message": f"from {a}"}}))
    check(f"{a} chat reaches the {b} socket (group message)",
          {a: await drain(ac), b: await drain(bc)}, {a: [], b: [note(f"from {a}")]})

    await bc.send(json.dumps({"action": "chat", "payload": {"message": f"from {b}"}}))
    check(f"{b} chat reaches the {a} socket (group message)",
          {a: await drain(ac), b: await drain(bc)}, {a: [note(f"from {b}")], b: []})

    announce = {"action": "announcement", "payload": {"text": "deploy"}}
    for name, base in ((a, a_addr), (b, b_addr)):
        await post(base, "/announce/lobby", {"text": "deploy"})
        check(f"{name} broadcast_event reaches both servers' sockets (channel event)",
              {a: await drain(ac), b: await drain(bc)}, {a: [announce], b: [announce]})

    # topics: same group name on both sides, seq and ints preserved
    ah, bh = await open_ws(a_addr, "/ws/topics"), await open_ws(b_addr, "/ws/topics")
    for ws in (ah, bh):
        await ws.send(json.dumps({"action": "subscribe", "topic": "room:lobby"}))
        await drain(ws)

    for n, (name, base) in enumerate(((a, a_addr), (b, b_addr))):
        seq = 7 + n
        await post(base, f"/topic/lobby?seq={seq}", {"body": f"{name} http", "likes": 3 + n})
        want = [room_event(f"{name} http", likes=3 + n, seq=seq)]
        check(f"{name} topic broadcast (seq={seq}) reaches both", {a: await drain(ah), b: await drain(bh)}, {a: want, b: want})

    for n, (name, ws) in enumerate(((b, bh), (a, ah))):
        await ws.send(json.dumps({"action": "post", "topic": "room:lobby", "payload": {"body": f"{name} post", "author": name, "likes": 5 + n}}))
        want = [room_event(f"{name} post", author=name, likes=5 + n)]
        check(f"a post on the {name} socket reaches both", {a: await drain(ah), b: await drain(bh)}, {a: want, b: want})

    # a dedicated topic route on b, fed by a
    br = await open_ws(b_addr, "/ws/topics/room/lobby")
    await drain(br)
    await post(a_addr, "/topic/lobby?seq=9", {"body": "to route"})
    want = [room_event("to route", seq=9)]
    check(f"{a} broadcast reaches a {b} dedicated topic route",
          {a: await drain(ah), b: await drain(bh), "route": await drain(br)}, {a: want, b: want, "route": want})

    # unsubscribe on b leaves the shared group
    await bh.send(json.dumps({"action": "unsubscribe", "topic": "room:lobby"}))
    await drain(bh)
    await post(a_addr, "/topic/lobby", {"body": "after leave"})
    want = [room_event("after leave")]
    check(f"after unsubscribing, the {b} socket gets nothing",
          {a: await drain(ah), b: await drain(bh), "route": await drain(br)}, {a: want, b: [], "route": want})

    for ws in (ac, bc, ah, bh, br):
        await ws.close()
    print(f"\n{'all passed' if not failures else f'{failures} failed'}")
    return 1 if failures else 0


def server(spec: str) -> tuple[str, str]:
    name, _, addr = spec.partition("=")
    if not addr:
        sys.exit(f"expected NAME=ADDR, got {spec!r}")
    return name, addr


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    sys.exit(asyncio.run(main(*server(sys.argv[1]), *server(sys.argv[2]))))
