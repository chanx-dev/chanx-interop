"""Check every implementation in impls.yaml against Python chanx, and against each other.

    docker compose up -d                  # two Redis, on 6387 and 6388
    uv run interop.py                     # every check, every implementation
    uv run interop.py go rs               # only these
    uv run interop.py --only client js    # one check: vectors, layers, server, cross or client
    uv run interop.py --case chat go      # one case file (cases/*/chat.yaml)
    uv run interop.py --record            # re-record cases/ from Python

The checks:

    vectors  vectors/ still matches what Python records, and each implementation's copies
             (on GitHub, or in its checkout) match vectors/
    layers   each Redis layer exchanges messages with fast-channels, channels_redis and the
             other implementations (layers.py)
    server   each twin answers the one-server cases in cases/server/ as recorded from Python
    cross    any two twins (and two processes of one) on one Redis answer the two-server
             cases in cases/server/ as recorded from Python
    client   each client library, through its driver, against each twin: cases/client/ as
             recorded from the Python client against the Python twin

Python takes part in every check too, so a change on the reference side shows up as a
stale recording. CHANX_INTEROP_REDIS overrides the Redis URLs; the `checkout` variable an
implementation names in impls.yaml (CHANX_GO, CHANX_RS) builds it from a local checkout.
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import os
import pathlib
import shlex
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from typing import Any, Iterator

from ruamel.yaml import YAML

import cases

HERE = pathlib.Path(__file__).resolve().parent
REDIS = os.environ.get("CHANX_INTEROP_REDIS", "redis://localhost:6387,redis://localhost:6388")
IMPLS: dict[str, dict[str, Any]] = YAML(typ="safe").load((HERE / "impls.yaml").read_text())
REFERENCE = next(name for name, impl in IMPLS.items() if impl.get("reference"))
CHECKS = ("vectors", "layers", "server", "cross", "client")

LOGS = pathlib.Path(tempfile.mkdtemp(prefix="chanx-interop-"))
failed: list[str] = []


def step(title: str) -> None:
    print(f"\n== {title}", flush=True)


def run(cmd: list[str] | str, label: str) -> bool:
    ok = subprocess.run(cmd, cwd=HERE, shell=isinstance(cmd, str)).returncode == 0
    if not ok:
        failed.append(label)
    return ok


# --- servers -------------------------------------------------------------------


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def twins(names: list[str], redis: str = "") -> Iterator[list[str]]:
    """Start one twin per name (with a Redis layer when `redis` is set); yields their host:port."""
    procs: list[subprocess.Popen[bytes]] = []
    bases: list[str] = []
    try:
        for name in names:
            port = free_port()
            fill = {"port": str(port), "redis": shlex.quote(redis), "python": shlex.quote(sys.executable)}
            impl = IMPLS[name]
            cmd = shlex.split(impl["twin"].format(**fill))
            env = {**os.environ, **{k: v.format(**{**fill, "redis": redis}) for k, v in impl.get("env", {}).items()}}
            log = (LOGS / f"{name}-{port}.log").open("ab")
            procs.append(subprocess.Popen(cmd, cwd=HERE, env=env, stdout=log, stderr=subprocess.STDOUT))
            wait_port(port, procs[-1], name)
            bases.append(f"localhost:{port}")
        yield bases
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()


def wait_port(port: int, proc: subprocess.Popen[bytes], name: str) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"the {name} twin exited with {proc.returncode}; see {LOGS}")
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"the {name} twin never listened on {port}; see {LOGS}")


# --- cases ---------------------------------------------------------------------


def report(outcomes: list[cases.Outcome], label: str, case: cases.Case) -> None:
    bad = [o for o in outcomes if not o.ok]
    differ = sum(1 for o in outcomes if o.ok and o.note)
    summary = f"{len(outcomes) - len(bad)}/{len(outcomes)} steps"
    if differ:
        summary += f", {differ} differ as recorded"
    print(f"{'ok  ' if not bad else 'FAIL'}  {label:<18} {summary}", flush=True)
    for o in bad:
        print(f"        step: {o.step.label}")
        if o.note:
            print(f"        recorded difference, {o.note}")
        print("        want: " + cases.show(o.want, o.recorded).replace("\n", "\n              "))
        print("        got:  " + cases.show(o.got).replace("\n", "\n              "))
    if bad:
        failed.append(f"{case.name} ({label})")


def check_server_case(case: cases.Case, names: list[str]) -> None:
    with twins(names, REDIS if case.servers > 1 else "") as bases:
        results = asyncio.run(cases.play(case, bases))
    report(cases.judge_server(case, names, results), " + ".join(names), case)


def driver(name: str) -> list[str]:
    return shlex.split(IMPLS[name]["client"].format(python=shlex.quote(sys.executable)))


def whole_floats(*names: str) -> bool:
    return all(IMPLS[name].get("whole_floats", True) for name in names)


def check_client_case(case: cases.Case, clients: list[str], servers: list[str]) -> None:
    """Every client against every server: one server process, each client in turn."""
    for server in servers:
        with twins([server]) as (base,):
            for client in clients:
                results = asyncio.run(cases.play_client(case, base, driver(client), HERE))
                outcomes = cases.judge_client(case, client, server, results, whole_floats(client, server))
                report(outcomes, f"{client} -> {server}", case)


def record(selected: list[cases.Case]) -> None:
    for case in selected:
        with twins([REFERENCE] * case.servers, REDIS if case.servers > 1 else "") as bases:
            if case.kind == "client":
                results = asyncio.run(cases.play_client(case, bases[0], driver(REFERENCE), HERE))
            else:
                results = asyncio.run(cases.play(case, bases))
        changed = case.record(results)
        print(f"{case.name}: {changed} step(s) re-recorded" if changed else f"{case.name}: unchanged")


# --- main ----------------------------------------------------------------------


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    others = [name for name in IMPLS if name != REFERENCE]
    parser.add_argument("impls", nargs="*", metavar="IMPL", help=f"default: {' '.join(others)}")
    parser.add_argument("--only", choices=CHECKS, action="append", help="run only this check (repeatable)")
    parser.add_argument("--case", action="append", help="only this case file (repeatable)")
    parser.add_argument("--record", action="store_true", help="re-record the cases' expectations from Python")
    args = parser.parse_args()

    if args.record:
        record([c for kind in cases.KINDS for c in cases.load_all(kind, args.case)])
        return 0

    unknown = set(args.impls) - set(others)
    if unknown:
        parser.error(f"unknown implementation {', '.join(sorted(unknown))}; impls.yaml has {', '.join(others)}")
    impls = args.impls or others
    checks = args.only or list(CHECKS)

    if checks != ["vectors"]:
        for name in impls:
            if build := IMPLS[name].get("build"):
                step(f"build {name}")
                if not run(build, f"build {name}"):
                    return 1

    if "vectors" in checks:
        step("golden vectors")
        run(["uv", "run", "gen_vectors.py", "--verify"], "vectors: vectors/ is stale")
        sources = []
        for name in impls:
            impl = IMPLS[name]
            if "vectors" in impl:
                checkout = os.environ.get(impl.get("checkout", ""), "")
                sources.append(f"{name}={checkout}" if checkout else name)
        if sources:
            run(["uv", "run", "gen_vectors.py", "--check", *sources], "vectors: copies differ")

    if "layers" in checks:
        peers = [name for name in impls if "layerpeer" in IMPLS[name]]
        step(f"layer interop ({' '.join(peers)})")
        queue = [name for name in peers if "queue" in IMPLS[name].get("layers", [])]
        lossy = [name for name in peers if IMPLS[name].get("whole_floats") is False]
        run(
            ["uv", "run", "layers.py", *(f"{name}={IMPLS[name]['layerpeer']}" for name in peers),
             "--queue", ",".join(queue), "--whole-floats", ",".join(lossy)],
            "layers",
        )

    everyone = [REFERENCE, *impls]
    server_cases = cases.load_all("server", args.case)
    if "server" in checks:
        for case in server_cases:
            if case.servers == 1:
                step(f"{case.name} ({len(case.steps)} steps, in-memory layers)")
                for name in everyone:
                    check_server_case(case, [name])

    if "cross" in checks:
        for case in server_cases:
            if case.servers == 2:
                step(f"{case.name} ({len(case.steps)} steps, two servers on Redis)")
                for pair in itertools.combinations_with_replacement(everyone, 2):
                    check_server_case(case, list(pair))

    if "client" in checks:
        clients = [name for name in everyone if "client" in IMPLS[name]]
        for case in cases.load_all("client", args.case):
            step(f"{case.name} ({len(case.steps)} steps, every client against every server)")
            check_client_case(case, clients, everyone)

    print()
    if failed:
        print("FAILED: " + ", ".join(failed))
        print(f"server logs: {LOGS}")
        return 1
    print(f"all checks passed ({' '.join(impls)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
