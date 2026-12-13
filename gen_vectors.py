"""Record golden vectors from the Python implementations, and check each sibling's copies.

    uv run gen_vectors.py                        # (re)write vectors/
    uv run gen_vectors.py --check go rs              # their copies on GitHub, main
    uv run gen_vectors.py --check go=chanx-dev/chanx-go@v2.3.0 rs=../chanx-rs
    CHANX_REPO=../chanx uv run gen_vectors.py    # also the sandbox AsyncAPI document

vectors/ holds what Python produces: protocol/ (group names, topic patterns, pyhumps),
layers/ (JSON and Fernet serializers), layers/redis/ (shard ring, msgpack) and asyncapi/
(the twin's document). Each implementation commits copies at its own paths (LAYOUTS);
--check reads them from GitHub (or a local checkout) and fails when one differs from vectors/. With CHANX_REPO pointing at a chanx
checkout, also asyncapi/sandbox_python.json, the document sandbox_fastapi serves (it is
not on PyPI).
"""

import argparse
import asyncio
import base64
import json
import os
import pathlib
import sys
import tempfile
import urllib.error
import urllib.request
from typing import Any

import humps
import msgpack
from chanx.core.topic import Topic
from chanx.utils.groups import safe_group_name
from cryptography.fernet import Fernet
from fast_channels.layers.redis.serializers import (
    JSONSerializer,
    MsgPackSerializer,
)
from fast_channels.layers.redis.utils import consistent_hash

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE / "vectors"

# Where each implementation keeps its copy of a vector, relative to its checkout.
LAYOUTS: dict[str, dict[str, str]] = {
    "go": {
        "protocol/safe_group_name.json": "testdata/safe_group_name.json",
        "protocol/patterns.json": "testdata/patterns.json",
        "protocol/humps.json": "testdata/humps.json",
        "layers/json.json": "layers/testdata/json.json",
        "layers/fernet.json": "layers/testdata/fernet.json",
        "layers/fernet_keys.json": "layers/testdata/fernet_keys.json",
        "layers/redis/consistent_hash.json": "layers/redis/testdata/consistent_hash.json",
        "layers/redis/msgpack.json": "layers/redis/testdata/msgpack.json",
    },
    "rs": {
        "protocol/safe_group_name.json": "testdata/safe_group_name.json",
        "protocol/patterns.json": "testdata/patterns.json",
        "protocol/humps.json": "testdata/humps.json",
        "layers/json.json": "testdata/layers/json.json",
        "layers/fernet.json": "testdata/layers/fernet.json",
        "layers/fernet_keys.json": "testdata/layers/fernet_keys.json",
        "layers/redis/consistent_hash.json": "testdata/layers/consistent_hash.json",
        "layers/redis/msgpack.json": "testdata/layers/msgpack.json",
        "asyncapi/twin_python.json": "testdata/asyncapi/twin_python.json",
    },
}


def write(rel: str, data: object) -> None:
    """Write a vector, leaving the file alone when only Fernet's random IVs would change."""
    path = ROOT / rel
    text = json.dumps(data, indent=2, ensure_ascii=False) + "\n"
    if path.exists() and same(rel, json.loads(path.read_text()), json.loads(text)):
        print("unchanged", rel)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    print("wrote", rel)


def typed(v: object) -> object:
    """Keep ints, floats and bytes distinguishable in JSON."""
    if isinstance(v, bool) or v is None or isinstance(v, str):
        return v
    if isinstance(v, int):
        return {"$i": str(v)}
    if isinstance(v, float):
        return {"$f": v}
    if isinstance(v, bytes):
        return {"$b": base64.b64encode(v).decode()}
    if isinstance(v, dict):
        return {k: typed(x) for k, x in v.items()}
    if isinstance(v, list | tuple):
        return [typed(x) for x in v]
    raise TypeError(type(v))


MESSAGES = [
    {"type": "handle_channel_event", "event_data": {"action": "notify", "payload": "hi"}},
    {
        "type": "handle_group_message",
        "message": {"action": "chat", "payload": {"message": "héllo ✓", "n": 4}},
        "exclude_current": True,
        "from_channel": "asgispecific.abc",
    },
    {
        "type": "handle_topic_event",
        "topic": "room:lobby",
        "seq": 2**40,
        "event_data": {"action": "room_event", "payload": {"body": "x", "likes": -3}},
    },
    {"type": "values", "f": 2.0, "g": 1.5, "none": None, "list": [1, [2, "a"], {"k": False}], "neg": -(2**31)},
    {"type": "bytes", "raw": b"\x00\x01binary"},
]


def layer_vectors() -> None:
    names = [f"asgi__group__room.{i}" for i in range(40)] + [
        "asgispecific.0123456789abcdef0123456789abcdef",
        "chat__group__chat_room",
        "",
        "ü",
    ]
    write(
        "layers/redis/consistent_hash.json",
        [
            {"name": n, "ring": r, "index": consistent_hash(n, r)}
            for n in names
            for r in range(1, 6)
        ],
    )
    write(
        "layers/redis/msgpack.json",
        [
            {
                "msgpack": base64.b64encode(msgpack.packb(m, use_bin_type=True)).decode(),
                "value": typed(m),
            }
            for m in MESSAGES
        ],
    )
    json_msgs = [m for m in MESSAGES if m["type"] != "bytes"]
    write(
        "layers/json.json",
        [
            {"json": JSONSerializer().serialize(m).decode(), "value": typed(m)}
            for m in json_msgs
        ],
    )

    # Fernet: a fixed IV and time so Go can reproduce the token byte for byte, and
    # tokens from the layer serializer (random IV) Go must decrypt.
    keys = ["first-key", "second-key"]
    ser = JSONSerializer(symmetric_encryption_keys=keys)
    fixed = []
    for i, m in enumerate(json_msgs):
        plain = ser.as_bytes(m)
        iv = bytes(range(i, i + 16))
        token = ser.crypter._fernets[0]._encrypt_from_parts(plain, 499162800, iv)
        fixed.append(
            {
                "key": keys[0],
                "plaintext": base64.b64encode(plain).decode(),
                "iv": base64.b64encode(iv).decode(),
                "time": 499162800,
                "token": token.decode(),
            }
        )
    rotated = JSONSerializer(symmetric_encryption_keys=["second-key"])
    write(
        "layers/fernet.json",
        {
            "fixed": fixed,
            "layer": [
                {"keys": keys, "token": ser.serialize(m).decode(), "value": typed(m)}
                for m in json_msgs
            ],
            # Encrypted with a key that is second in the receiver's list: rotation.
            "rotated": [
                {"keys": keys, "token": rotated.serialize(m).decode(), "value": typed(m)}
                for m in json_msgs
            ],
            "msgpack_layer": [
                {
                    "keys": keys,
                    "token": base64.b64encode(
                        MsgPackSerializer(symmetric_encryption_keys=keys).serialize(m)
                    ).decode(),
                    "value": typed(m),
                }
                for m in MESSAGES
            ],
        },
    )
    # The raw spec key form, to check the derivation separately.
    write(
        "layers/fernet_keys.json",
        [
            {
                "key": k,
                "fernet": ser.make_fernet(k)._signing_key.hex()
                + ser.make_fernet(k)._encryption_key.hex(),
            }
            for k in keys
        ],
    )
    assert Fernet  # imported for the private API used above


def protocol_vectors() -> None:
    group_cases = [
        (("user", 42), "notification"),
        (("room", "Weekly Sync!"), None),
        (("room:lobby",), "RoomTopic"),
        (("a/b c",), "X"),
        (("--x--", "", "y"), None),
        (("x" * 120,), "RoomTopic"),
        (("run:" + "y" * 98,), "RunTopic"),
        (("é ü ✓",), "T"),
        (("a" * 99,), None),
        (("a" * 100,), None),
    ]
    write(
        "protocol/safe_group_name.json",
        [
            {"parts": [str(p) for p in parts], "namespace": ns, "name": safe_group_name(*parts, namespace=ns)}
            for parts, ns in group_cases
        ],
    )

    class PTopic(Topic):  # type: ignore[type-arg]
        pattern = ""

    patterns = []
    for pattern, topics in [
        ("room:{room_name}", ["room:lobby", "room:a:b", "room:", "other:x", "room:a.b-c"]),
        ("run:{run_id}:step:{step}", ["run:1:step:2", "run:1:step:", "run:a:b:step:2"]),
        ("plain", ["plain", "plainx"]),
        ("v{n}.x", ["v1.x", "v1x"]),
    ]:
        cls = type("T", (Topic,), {"pattern": pattern})
        patterns.append(
            {
                "pattern": pattern,
                "params": list(cls.param_names),
                "parse": [{"topic": t, "params": cls.parse(t)} for t in topics],
            }
        )
    write("protocol/patterns.json", patterns)

    words = [
        "hello_world", "helloWorld", "HelloWorld", "APIResponse", "status_code",
        "room_name", "a", "", "_private", "__dunder__", "already_camelCase", "with-dash",
        "ID", "user_id", "userID", "HTTPServerError", "x1_y2", "version", "v2_api",
        "snake__double", "trailing_", "ChatMessage", "ChatConsumer", "RoomTopic",
        "SystemNotify", "PingMessage", "JobResult", "XMLHttpRequest", "getHTTPResponse",
        "simple", "two words", "123", "a_1", "a1B2", "UPPER", "Upper_case",
    ]
    write(
        "protocol/humps.json",
        {
            "words": [
                {
                    "in": w,
                    "camelize": humps.camelize(w),
                    "decamelize": humps.decamelize(w),
                    "depascalize": humps.depascalize(w),
                    "pascalize": humps.pascalize(w),
                }
                for w in words
            ],
            "nested": [
                {
                    "in": v,
                    "camelize": humps.camelize(v),
                    "decamelize": humps.decamelize(v),
                }
                for v in [
                    {"action": "chat", "payload": {"room_name": "x", "status_code": 1, "nested_list": [{"inner_key": 1}, "plain_string"]}},
                    {"action": "chat", "payload": {"roomName": "x", "statusCode": 1, "nestedList": [{"innerKey": 1}]}},
                ]
            ],
        },
    )


def sandbox_asyncapi(repo: str) -> None:
    sys.path.insert(0, repo)
    os.chdir(repo)  # main.py mounts sandbox_fastapi/static relative to the checkout
    from chanx.fast_channels import asyncapi_spec_json
    from sandbox_fastapi.main import app, asyncapi_conf
    from starlette.requests import Request

    scope = {
        "type": "http", "method": "GET", "path": "/asyncapi.json", "query_string": b"",
        "headers": [(b"host", b"localhost:8000")], "scheme": "http", "server": ("localhost", 8000),
    }
    resp = asyncio.run(asyncapi_spec_json(request=Request(scope), app=app, config=asyncapi_conf))
    write("asyncapi/sandbox_python.json", json.loads(bytes(resp.body)))


def twin_asyncapi() -> None:
    """The AsyncAPI document of twin/app.py, as served on localhost:8000."""
    sys.path.insert(0, str(HERE / "twin"))
    from app import app, ws  # noqa: F401  (registers the consumers)
    from chanx.fast_channels import asyncapi_spec_json
    from chanx.fast_channels.type_defs import AsyncAPIConfig
    from starlette.requests import Request

    scope = {
        "type": "http", "method": "GET", "path": "/asyncapi.json", "query_string": b"",
        "headers": [(b"host", b"localhost:8000")], "scheme": "http", "server": ("localhost", 8000),
    }
    conf = AsyncAPIConfig(title="Twin", version="1.0.0", description=None)
    resp = asyncio.run(asyncapi_spec_json(request=Request(scope), app=app, config=conf))
    write("asyncapi/twin_python.json", json.loads(bytes(resp.body)))


def untyped(v: object) -> object:
    """The inverse of typed()."""
    if isinstance(v, dict):
        if len(v) == 1 and "$i" in v:
            return int(v["$i"])
        if len(v) == 1 and "$f" in v:
            return float(v["$f"])
        if len(v) == 1 and "$b" in v:
            return base64.b64decode(v["$b"])
        return {k: untyped(x) for k, x in v.items()}
    if isinstance(v, list):
        return [untyped(x) for x in v]
    return v


def same_fernet(want: dict, got: dict) -> bool:
    """The layer sections were encrypted with a random IV: decrypt them instead of comparing tokens."""
    if want["fixed"] != got["fixed"] or set(want) != set(got):
        return False
    for section, cases in got.items():
        if section == "fixed":
            continue
        if [c["value"] for c in cases] != [c["value"] for c in want[section]]:
            return False
        for c in cases:
            if section == "msgpack_layer":
                ser = MsgPackSerializer(symmetric_encryption_keys=c["keys"])
                token = base64.b64decode(c["token"])
            else:
                ser, token = JSONSerializer(symmetric_encryption_keys=c["keys"]), c["token"].encode()
            if typed(ser.deserialize(token)) != typed(untyped(c["value"])):
                return False
    return True


def same(rel: str, want: Any, got: Any) -> bool:
    return same_fernet(want, got) if rel == "layers/fernet.json" else want == got


# Where each implementation lives on GitHub, for --check NAME without a source.
REPOS = {"go": "chanx-dev/chanx-go", "rs": "chanx-dev/chanx-rs"}


def reader(source: str) -> tuple[str, Any]:
    """A function reading a file of SOURCE: a local checkout, or OWNER/REPO[@REF] on GitHub."""
    if pathlib.Path(source).is_dir():
        root = pathlib.Path(source)
        return str(root), lambda rel: (root / rel).read_text() if (root / rel).exists() else None
    repo, _, ref = source.partition("@")
    ref = ref or "main"

    def fetch(rel: str) -> str | None:
        url = f"https://raw.githubusercontent.com/{repo}/{ref}/{rel}"
        try:
            with urllib.request.urlopen(url, timeout=30) as resp:
                return resp.read().decode()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            raise

    return f"github.com/{repo}@{ref}", fetch


def check(specs: list[str]) -> int:
    failures = 0
    for spec in specs:
        name, _, source = spec.partition("=")
        if name not in LAYOUTS:
            sys.exit(f"no layout for {name!r}; known: {', '.join(LAYOUTS)}")
        where, read = reader(source or REPOS[name])
        print(f"{name}: {where}")
        for ours, theirs in LAYOUTS[name].items():
            text = read(theirs)
            if text is None:
                status = "MISSING"
            elif not same(ours, json.loads((ROOT / ours).read_text()), json.loads(text)):
                status = "DIFFERS"
            else:
                status = "ok"
            failures += status != "ok"
            print(f"  {status:7}  {theirs}  (vectors/{ours})")
    return 1 if failures else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--check", nargs="+", metavar="NAME[=SOURCE]",
        help="compare an implementation's copies with vectors/ instead of writing; SOURCE is OWNER/REPO[@REF] or a local checkout, default its main branch on GitHub",
    )
    parser.add_argument("--verify", action="store_true", help="record into a temporary directory and fail if vectors/ differs")
    args = parser.parse_args()
    if args.check:
        sys.exit(check(args.check))
    committed = ROOT
    if args.verify:
        ROOT = pathlib.Path(tempfile.mkdtemp())
    layer_vectors()
    protocol_vectors()
    twin_asyncapi()
    if repo := os.environ.get("CHANX_REPO"):
        sandbox_asyncapi(repo)
    if args.verify:
        stale = [
            str(p.relative_to(ROOT)) for p in sorted(ROOT.rglob("*.json"))
            if not (committed / p.relative_to(ROOT)).exists()
            or not same(str(p.relative_to(ROOT)), json.loads((committed / p.relative_to(ROOT)).read_text()), json.loads(p.read_text()))
        ]
        for rel in stale:
            print("STALE  vectors/" + rel)
        print("vectors/ matches what Python records now" if not stale else "run `uv run gen_vectors.py` and review the diff")
        sys.exit(1 if stale else 0)
