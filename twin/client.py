"""The client driver on Python chanx: one connection, driven by JSON lines on stdin.

    python twin/client.py      # then, one command per line, one result line each:

    {"op": "connect", "url": "ws://host:port/path"}             {"ok": true} | {"failed": "..."}
    {"op": "send", "action": a, "payload": p, "topic": t?}      {"ok": true}
    {"op": "request", "action": a, "payload": p, "topic": t?}   {"reply": {"action", "payload"}} | {"error": payload}
    {"op": "subscribe" | "unsubscribe", "topic": t}             {"ok": true} | {"error": payload}
    {"op": "receive", "quiet": s}                               {"frames": [{"action", "payload", "topic"?, "seq"?}]}
    {"op": "closed", "timeout": s}                              {"closed": code} | {"open": true}
    {"op": "close"}                                             {"ok": true}

`receive` returns what the client handed the application since the last `receive`, once
nothing more arrives for `quiet` seconds. Every implementation's driver (go/cmd/client,
rs/src/bin/client.rs, js/client.js) speaks the same lines.

Python chanx ships its client as the base classes `chanx generate-client` copies into a
generated client (chanx.client_generator.base); this driver uses them without a
generated subclass. They have no request without a topic, so `request` without one is
correlated through the connection's own pending-reply table.
"""

import asyncio
import json
import sys
from typing import Any, Literal

from chanx.client_generator.base.errors import ProblemDetails
from chanx.client_generator.base.topic_client import BaseTopicConnection, BaseTopicHandle
from pydantic import BaseModel

TIMEOUT = 5.0


class Nothing(BaseModel):
    """No message is typed: every frame reaches the driver as the raw dict."""

    action: Literal["\0"]


inbox: list[dict[str, Any]] = []
arrived = asyncio.Event()


def deliver(frame: dict[str, Any]) -> None:
    inbox.append(frame)
    arrived.set()


class Connection(BaseTopicConnection):
    path = ""
    incoming_message = Nothing

    async def handle_invalid_message(self, py_object: dict[str, Any]) -> None:
        deliver(py_object)

    async def handle_error_message(self, problem: ProblemDetails | None, frame: dict[str, Any]) -> None:
        deliver(frame)

    async def handle_websocket_connection_error(self, e: Exception) -> None:
        self.failure = e


class Handle(BaseTopicHandle):
    incoming_message = Nothing

    async def handle_invalid_message(self, py_object: dict[str, Any]) -> None:
        deliver(py_object)

    async def handle_error_message(self, problem: ProblemDetails | None, frame: dict[str, Any]) -> None:
        deliver(frame)


def handle(conn: Connection, topic: str) -> BaseTopicHandle:
    if topic not in conn.handles:
        conn.topic(type("Topic", (Handle,), {"pattern": topic.replace("{", "{{").replace("}", "}}")}))
    return conn.handles[topic]


def event(frame: dict[str, Any]) -> dict[str, Any]:
    out = {"action": frame.get("action"), "payload": frame.get("payload")}
    for key in ("topic", "seq"):
        if frame.get(key) is not None:
            out[key] = frame[key]
    return out


def answer(frame: dict[str, Any]) -> dict[str, Any]:
    if frame.get("action") == "error":
        return {"error": frame.get("payload")}
    return {"reply": {"action": frame.get("action"), "payload": frame.get("payload")}}


class Driver:
    conn: Connection
    task: asyncio.Task[None]

    async def connect(self, url: str) -> dict[str, Any]:
        self.conn = Connection(url)
        self.conn.failure = None
        self.task = asyncio.create_task(self.conn.handle())
        # handle() sets .websocket once the handshake is done.
        while not hasattr(self.conn, "websocket"):
            if self.task.done():
                return {"failed": str(self.conn.failure)}
            await asyncio.sleep(0.01)
        return {"ok": True}

    async def send(self, action: str, payload: Any = None, topic: str | None = None) -> dict[str, Any]:
        data = {"action": action, "payload": payload}
        if topic is None:
            await self.conn.send_json(data)
        else:
            await self.conn.send_topic(topic, data)
        return {"ok": True}

    async def request(self, action: str, payload: Any = None, topic: str | None = None) -> dict[str, Any]:
        data = {"action": action, "payload": payload}
        if topic is not None:
            return answer(await self.conn.request(topic, data, timeout=TIMEOUT))
        ref = self.conn._next_ref()
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self.conn._pending[ref] = future
        try:
            await self.conn.send_json({**data, "version": 1, "ref": ref})
            return answer(await asyncio.wait_for(future, TIMEOUT))
        finally:
            self.conn._pending.pop(ref, None)

    async def subscribe(self, topic: str) -> dict[str, Any]:
        reply = await handle(self.conn, topic).subscribe()
        return {"error": reply.payload} if reply.action == "error" else {"ok": True}

    async def unsubscribe(self, topic: str) -> dict[str, Any]:
        reply = await handle(self.conn, topic).unsubscribe()
        return {"error": reply.payload} if reply.action == "error" else {"ok": True}

    async def receive(self, quiet: float = 0.2) -> dict[str, Any]:
        while True:
            arrived.clear()
            try:
                await asyncio.wait_for(arrived.wait(), quiet)
            except TimeoutError:
                break
        frames = [event(f) for f in inbox]
        inbox.clear()
        return {"frames": frames}

    async def closed(self, timeout: float = 2.0) -> dict[str, Any]:
        try:
            await asyncio.wait_for(asyncio.shield(self.task), timeout)
        except TimeoutError:
            return {"open": True}
        return {"closed": self.conn.websocket.close_code}

    async def close(self) -> dict[str, Any]:
        await self.conn.disconnect()
        await self.task
        return {"ok": True}


async def main() -> None:
    driver = Driver()
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    while line := await reader.readline():
        command = json.loads(line)
        op = command.pop("op")
        try:
            result = await getattr(driver, op)(**command)
        except Exception as e:  # reported, not fatal: the runner compares it
            result = {"failed": f"{type(e).__name__}: {e}"}
        print(json.dumps(result), flush=True)
        if op == "close":
            return


if __name__ == "__main__":
    asyncio.run(main())
