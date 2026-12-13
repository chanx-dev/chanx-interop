"""Check every implementation in impls.yaml against Python chanx, and against each other.

    docker compose up -d                  # two Redis, on 6387 and 6388
    uv run interop.py                     # every check, every implementation
    uv run interop.py go rs               # only these
    uv run interop.py --only cases js     # one check: vectors, layers, cases or cross
    uv run interop.py --case chat go      # one case file
    uv run interop.py --record            # re-record cases/*.yaml from the Python twin

The checks:

    vectors  vectors/ still matches what Python records, and each implementation's copies
             (on GitHub, or in its checkout) match vectors/
    layers   each Redis layer exchanges messages with fast-channels, channels_redis and the
             other implementations (layers.py)
    cases    each twin answers the one-server cases in cases/ as recorded from Python
    cross    any two twins (and two processes of one) on one Redis answer the two-server
             cases as recorded from Python

Python runs every case too, so a change on the reference side shows up as a stale
recording. CHANX_INTEROP_REDIS overrides the Redis URLs; the `checkout` variable an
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
CHECKS = ("vectors", "layers", "cases", "cross")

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


def check_case(case: cases.Case, names: list[str]) -> None:
    label = " + ".join(names) if len(names) > 1 else names[0]
    with twins(names, REDIS if case.servers > 1 else "") as bases:
        results = asyncio.run(cases.play(case, bases))
    outcomes = cases.judge(case, names, results)
    bad = [o for o in outcomes if not o.ok]
    differ = sum(1 for o in outcomes if o.ok and o.note)
    summary = f"{len(outcomes) - len(bad)}/{len(outcomes)} steps"
    if differ:
        summary += f", {differ} differ as recorded"
    print(f"{'ok  ' if not bad else 'FAIL'}  {label:<16} {summary}", flush=True)
    for o in bad:
        print(f"        step: {o.step.label}")
        if o.note:
            print(f"        recorded difference, {o.note}")
        print("        want: " + cases.show(o.want).replace("\n", "\n              "))
        print("        got:  " + cases.show(o.got).replace("\n", "\n              "))
    if bad:
        failed.append(f"{case.name} ({label})")


def record(selected: list[cases.Case]) -> None:
    for case in selected:
        with twins([REFERENCE] * case.servers, REDIS if case.servers > 1 else "") as bases:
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

    selected = cases.load_all(args.case)
    if args.record:
        record(selected)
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

    if "cases" in checks:
        for case in selected:
            if case.servers == 1:
                step(f"{case.name} ({len(case.steps)} steps, in-memory layers)")
                for name in [REFERENCE, *impls]:
                    check_case(case, [name])

    if "cross" in checks:
        everyone = [REFERENCE, *impls]
        for case in selected:
            if case.servers == 2:
                step(f"{case.name} ({len(case.steps)} steps, two servers on Redis)")
                for pair in itertools.combinations_with_replacement(everyone, 2):
                    check_case(case, list(pair))

    print()
    if failed:
        print("FAILED: " + ", ".join(failed))
        print(f"server logs: {LOGS}")
        return 1
    print(f"all checks passed ({' '.join(impls)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
