"""Exchange messages over Redis between the Python channel layers and every peer, both ways.

    uv run layers.py go=/path/to/layerpeer rs=/path/to/layerpeer js="node js/layerpeer.js" \
        [--queue rs] [--only go]

A peer is a command that takes the layerpeer flags (see README.md):

    -hosts a,b -prefix p -format msgpack|json -keys k1,k2 [-layer pubsub|queue]
    -mode recv -group g -n N     prints "READY <channel>", then one typed JSON line per message
    -mode send -group g -msg M   group_send
    -mode send -channel c -msg M send

Checked: Python (fast-channels and channels_redis) to each peer and back, then every pair
of peers both ways. The Redis queue layer is exercised for the peers named in --queue.
Peers named in --whole-floats cannot tell 2.0 from 2 (JavaScript numbers): in a case one
of them takes part in, a whole float may arrive as the equal int; nothing else is relaxed.
"""

import argparse
import asyncio
import itertools
import json
import os
import shlex
import sys
import uuid
from dataclasses import dataclass
from typing import Any

from channels_redis.core import RedisChannelLayer as ChannelsRedisQueue
from channels_redis.pubsub import RedisPubSubChannelLayer as ChannelsRedisPubSub
from fast_channels.layers.redis import RedisChannelLayer as FastChannelsQueue
from fast_channels.layers.redis import RedisPubSubChannelLayer as FastChannelsPubSub

HOSTS = os.environ.get("CHANX_INTEROP_REDIS", "redis://localhost:6387,redis://localhost:6388").split(",")
PREFIX = "chanxinterop"

PUBSUB = {"fast_channels": FastChannelsPubSub, "channels_redis": ChannelsRedisPubSub}
QUEUE = {"fast_channels": FastChannelsQueue, "channels_redis": ChannelsRedisQueue}

# The three dicts chanx puts on the layer, with value types that must survive.
MESSAGES: list[dict[str, Any]] = [
    {
        "type": "handle_topic_event",
        "topic": "room:lobby",
        "seq": 7,
        "event_data": {
            "action": "room_event",
            "payload": {
                "body": "héllo ✓ 🎉",
                "ratio": 1.5,
                "whole_float": 2.0,
                "ok": True,
                "none": None,
                "nested": [1, "a", [2, {"deep": False}]],
                "big": 2**40,
                "negative": -3,
            },
        },
    },
    {"type": "handle_topic_event", "topic": "room:lobby", "seq": None, "event_data": {"action": "x", "payload": None}},
    {
        "type": "handle_group_message",
        "message": {"action": "chat_notification", "payload": {"room": "lobby", "message": "hi"}},
        "exclude_current": True,
        "from_channel": "chanxinteropspecific.abc",
    },
    {"type": "handle_channel_event", "event_data": {"action": "announcement_event", "payload": {"text": "x"}}},
]


def typed(v: Any) -> Any:
    """Render a value so ints and floats stay distinguishable in JSON (mirrors layerpeer)."""
    if isinstance(v, dict):
        return {k: typed(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [typed(x) for x in v]
    if isinstance(v, float):
        return {"$f": v}
    return v


def whole_floats_as_ints(v: Any) -> Any:
    """typed() output, with {"$f": 2.0} read as 2."""
    if isinstance(v, dict):
        if set(v) == {"$f"} and float(v["$f"]).is_integer():
            return int(v["$f"])
        return {k: whole_floats_as_ints(x) for k, x in v.items()}
    if isinstance(v, list):
        return [whole_floats_as_ints(x) for x in v]
    return v


def same(got: Any, want: Any, lossy: bool) -> bool:
    """Compare typed() values; `lossy` when a peer without whole floats takes part."""
    return got == want or (lossy and whole_floats_as_ints(got) == whole_floats_as_ints(want))


@dataclass(frozen=True)
class Peer:
    name: str
    cmd: list[str]
    whole_floats: bool = True

    async def run(self, kind: str, hosts: list[str], fmt: str, keys: list[str] | None, *args: str) -> asyncio.subprocess.Process:
        flags = ["-hosts", ",".join(hosts), "-prefix", PREFIX, "-format", fmt, "-keys", ",".join(keys or [])]
        if kind != "pubsub":
            flags = ["-layer", kind, *flags]
        return await asyncio.create_subprocess_exec(
            *self.cmd, *flags, *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )


@dataclass(frozen=True)
class Python:
    name: str  # fast_channels or channels_redis

    def layer(self, kind: str, hosts: list[str], fmt: str, keys: list[str] | None) -> Any:
        impls = PUBSUB if kind == "pubsub" else QUEUE
        return impls[self.name](hosts=hosts, prefix=PREFIX, serializer_format=fmt, symmetric_encryption_keys=keys)


Side = Peer | Python


async def receive_on_peer(peer: Peer, send: Any, kind: str, hosts: list[str], fmt: str, recv_keys: list[str] | None, lossy: bool) -> list[str]:
    """`send(group, channel)` delivers every message to the group and to the channel; the peer receives."""
    group = f"g{uuid.uuid4().hex[:12]}"
    proc = await peer.run(kind, hosts, fmt, recv_keys, "-mode", "recv", "-group", group, "-n", str(2 * len(MESSAGES)))
    assert proc.stdout and proc.stderr
    try:
        ready = (await asyncio.wait_for(proc.stdout.readline(), 10)).decode().split()
    except TimeoutError:
        proc.kill()
        return [f"{peer.name} never became ready"]
    if len(ready) != 2 or ready[0] != "READY":
        await proc.wait()
        return [f"{peer.name} did not start: {(await proc.stderr.read()).decode().strip()}"]
    problems = await send(group, ready[1])
    # The group and the channel can live on different shards, so only the order within
    # each of the two streams is guaranteed, not how they interleave.
    streams = [0, 0]
    for _ in range(2 * len(MESSAGES)):
        line = (await asyncio.wait_for(proc.stdout.readline(), 10)).decode().strip()
        if line == "TIMEOUT" or not line:
            problems.append(f"{peer.name} received nothing")
            break
        got = json.loads(line)
        ahead, behind = max(streams), min(streams)
        if ahead < len(MESSAGES) and same(got, typed(MESSAGES[ahead]), lossy):
            streams[streams.index(ahead)] += 1
        elif same(got, typed(MESSAGES[behind]), lossy):
            streams[streams.index(behind)] += 1
        else:
            problems.append(f"{peer.name} got {line}\n          want {json.dumps(typed(MESSAGES[behind]))}")
    await proc.wait()
    return problems


async def peer_sends(peer: Peer, kind: str, hosts: list[str], fmt: str, keys: list[str] | None, target: list[str], msg: dict[str, Any]) -> str | None:
    proc = await peer.run(kind, hosts, fmt, keys, "-mode", "send", *target, "-msg", json.dumps(typed(msg)))
    _, err = await proc.communicate()
    return f"{peer.name} send failed: {err.decode().strip()}" if proc.returncode else None


async def case(kind: str, sender: Side, receiver: Side, hosts: list[str], fmt: str, send_keys: list[str] | None, recv_keys: list[str] | None) -> list[str]:
    lossy = any(isinstance(side, Peer) and not side.whole_floats for side in (sender, receiver))
    if isinstance(receiver, Peer):
        if isinstance(sender, Python):
            py = sender.layer(kind, hosts, fmt, send_keys)

            async def send(group: str, channel: str) -> list[str]:
                for msg in MESSAGES:
                    await py.group_send(group, msg)
                    await py.send(channel, msg)
                return []

            try:
                return await receive_on_peer(receiver, send, kind, hosts, fmt, recv_keys, lossy)
            finally:
                await py.flush()

        assert isinstance(sender, Peer)
        peer = sender

        async def send(group: str, channel: str) -> list[str]:
            problems = []
            for msg in MESSAGES:
                for target in (["-group", group], ["-channel", channel]):
                    if err := await peer_sends(peer, kind, hosts, fmt, send_keys, target, msg):
                        problems.append(err)
            return problems

        return await receive_on_peer(receiver, send, kind, hosts, fmt, recv_keys, lossy)

    # A Python layer receives what a peer sends.
    assert isinstance(sender, Peer)
    group = f"g{uuid.uuid4().hex[:12]}"
    py = receiver.layer(kind, hosts, fmt, recv_keys)
    channel = await py.new_channel()
    await py.group_add(group, channel)
    problems = []
    try:
        for msg in MESSAGES:
            for target in (["-group", group], ["-channel", channel]):
                if err := await peer_sends(sender, kind, hosts, fmt, send_keys, target, msg):
                    problems.append(err)
                    continue
                try:
                    got = await asyncio.wait_for(py.receive(channel), 5)
                except TimeoutError:
                    problems.append(f"python received nothing ({target[0]})")
                    continue
                if not same(typed(got), typed(msg), lossy):
                    problems.append(f"python got {json.dumps(typed(got))}\n          want {json.dumps(typed(msg))}")
    finally:
        await py.flush()
    return problems


def label(side: Side) -> str:
    return f"py:{side.name}" if isinstance(side, Python) else side.name


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("peers", nargs="+", metavar="NAME=COMMAND")
    parser.add_argument("--queue", default="", help="comma-separated peers that also have the Redis queue layer")
    parser.add_argument("--whole-floats", default="", help="comma-separated peers that send and read a whole float as an int")
    parser.add_argument("--no-pairs", action="store_true", help="only check each peer against Python")
    args = parser.parse_args()
    lossy = {n for n in args.whole_floats.split(",") if n}
    peers = []
    for spec in args.peers:
        name, _, cmd = spec.partition("=")
        if not cmd:
            parser.error(f"expected NAME=COMMAND, got {spec!r}")
        peers.append(Peer(name, shlex.split(cmd), whole_floats=name not in lossy))
    with_queue = {n for n in args.queue.split(",") if n}

    one, two = HOSTS[:1], HOSTS[:2]
    k = ["first-key", "second-key"]
    cases: list[tuple[str, Side, Side, list[str], str, list[str] | None, list[str] | None]] = []
    for peer in peers:
        for kind in ("pubsub", "queue") if peer.name in with_queue else ("pubsub",):
            for py, fmt, keys, hosts in itertools.product(PUBSUB, ["msgpack", "json"], [None, k], [one, two]):
                cases.append((kind, Python(py), peer, hosts, fmt, keys, keys))
                cases.append((kind, peer, Python(py), hosts, fmt, keys, keys))
            # Key rotation: the receiver knows the sender's key as its second key.
            for py in PUBSUB:
                cases.append((kind, Python(py), peer, two, "msgpack", ["old"], ["new", "old"]))
                cases.append((kind, peer, Python(py), two, "msgpack", ["old"], ["new", "old"]))
    if not args.no_pairs:
        for a, b in itertools.permutations(peers, 2):
            kinds = ("pubsub", "queue") if {a.name, b.name} <= with_queue else ("pubsub",)
            for kind, fmt, keys in itertools.product(kinds, ["msgpack", "json"], [None, k]):
                cases.append((kind, a, b, two, fmt, keys, keys))
            cases.append(("pubsub", a, b, two, "msgpack", ["old"], ["new", "old"]))

    failures = 0
    for kind, sender, receiver, hosts, fmt, send_keys, recv_keys in cases:
        problems = await case(kind, sender, receiver, hosts, fmt, send_keys, recv_keys)
        text = (
            f"{label(sender):>17} -> {label(receiver):<17} {kind:6} {fmt:7} shards={len(hosts)} "
            f"keys={send_keys or '-'}" + (f"->{recv_keys}" if recv_keys != send_keys else "")
        )
        print(("ok  " if not problems else "FAIL") + "  " + text, flush=True)
        for p in problems[:3]:
            print("        " + p)
        failures += bool(problems)
    print(f"\n{len(cases) - failures}/{len(cases)} cases passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
