#!/usr/bin/env python3
# Copyright (C) 2026 The Labaz Authors
# SPDX-License-Identifier: Apache-2.0

"""Runs ceph's s3-tests against Labaz's s3 facade, one server for all of
them. See README.md."""

import argparse
import os
import secrets
import signal
import socket
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

READY_LINE = "labaz: ready"
# The users the tests' configuration must name. Labaz has no users: each is
# one more key, and every key may do everything.
USERS = ["s3 main", "s3 alt", "s3 tenant", "iam", "iam root", "iam alt root"]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_labaz(binary: Path, workdir: Path, keys: dict[str, tuple[str, str]], extra: list[str]) -> tuple[subprocess.Popen, int]:
    port = free_port()
    log_path = workdir / "labaz.log"
    cmd = [str(binary), "--smp", "1", "-m", "1G", "--overprovisioned",
           "--data-dir", str(workdir / "data"), "--facade", f"s3:http={port}"]
    for access, secret in keys.values():
        cmd += ["--s3-key", f"{access}:{secret}"]
    with open(log_path, "w") as log:
        proc = subprocess.Popen(cmd + extra, stdout=log, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 30
    while READY_LINE not in log_path.read_text(errors="replace"):
        if proc.poll() is not None or time.monotonic() > deadline:
            proc.kill()
            raise RuntimeError(f"labaz did not start, see {log_path}")
        time.sleep(0.05)
    return proc, port


def write_config(path: Path, port: int, keys: dict[str, tuple[str, str]]):
    lines = ["[DEFAULT]", "host = 127.0.0.1", f"port = {port}", "is_secure = False", "ssl_verify = False",
             "", "[fixtures]", "bucket prefix = labaz-{random}-"]
    for user, (access, secret) in keys.items():
        name = user.replace(" ", "-")
        lines += ["", f"[{user}]", f"access_key = {access}", f"secret_key = {secret}",
                  f"user_id = {name}", f"display_name = {name}", f"email = {name}@example.com"]
        if user == "s3 main":
            # The region that the tests of signing sign requests for.
            lines.append("api_name = default")
        if user == "s3 tenant":
            lines.append("tenant = tenant")
    path.write_text("\n".join(lines) + "\n")


def read_report(path: Path) -> dict[str, list[str]]:
    """{"passed" | "failed" | "skipped": [test]} of pytest's JUnit report. A
    test whose setup or teardown fails is a failed one."""
    outcome: dict[str, str] = {}
    for case in ET.parse(path).getroot().iter("testcase"):
        test = f"{case.get('classname').rsplit('.', 1)[-1]}.py {case.get('name')}"
        tags = {child.tag for child in case}
        if tags & {"failure", "error"}:
            outcome[test] = "failed"
        elif "skipped" in tags:
            outcome.setdefault(test, "skipped")
        else:
            outcome.setdefault(test, "passed")
    return {k: [t for t, o in outcome.items() if o == k] for k in ("passed", "failed", "skipped")}


def main():
    here = Path(__file__).resolve().parent
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--labaz", type=Path, required=True, help="the labaz binary")
    p.add_argument("--tests", type=Path, required=True, help="the directory fetch.sh fetched s3-tests into")
    p.add_argument("--output", type=Path, required=True, help="a new directory for logs and reports")
    p.add_argument("--exclusions", type=Path, default=here / "exclusions.txt")
    p.add_argument("--timeout", type=int, default=120, help="seconds a test may run")
    p.add_argument("--labaz-arg", action="append", default=[], help="an extra argument for labaz; can be repeated")
    p.add_argument("tests_to_run", nargs="*", metavar="test",
                   help="tests to run, as pytest names them (s3tests/functional/test_s3.py::test_bucket_list_empty); "
                        "all of them by default")
    args = p.parse_args()
    args.labaz = args.labaz.resolve()
    args.tests = args.tests.resolve()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)

    keys = {user: ("LABAZ" + secrets.token_hex(8).upper(), secrets.token_hex(20)) for user in USERS}
    labaz, port = start_labaz(args.labaz, args.output, keys, args.labaz_arg)
    config = args.output / "s3tests.conf"
    write_config(config, port, keys)
    report = args.output / "report.xml"
    excluded_count = args.output / "excluded"
    # Nothing of the user's AWS configuration, and no looking for credentials
    # where there are none.
    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    env.update({
        "S3TEST_CONF": str(config),
        "PYTHONPATH": os.pathsep.join(filter(None, [str(here), env.get("PYTHONPATH")])),
        "AWS_CONFIG_FILE": str(args.output / "no-aws-config"),
        "AWS_SHARED_CREDENTIALS_FILE": str(args.output / "no-aws-credentials"),
        "AWS_EC2_METADATA_DISABLED": "true",
    })
    cmd = [sys.executable, "-m", "pytest", "-p", "labaz_plugin", "-p", "no:cacheprovider", "-q", "-rfE",
           f"--timeout={args.timeout}", f"--junitxml={report}",
           f"--exclusions={args.exclusions.resolve()}", f"--excluded-count={excluded_count}",
           *(args.tests_to_run or ["s3tests/functional"])]
    start = time.monotonic()
    try:
        with open(args.output / "test.log", "w") as log:
            rc = subprocess.run(cmd, env=env, cwd=args.tests, stdout=log, stderr=subprocess.STDOUT).returncode
    finally:
        if labaz.poll() is None:
            labaz.send_signal(signal.SIGTERM)
            try:
                labaz.wait(timeout=30)
            except subprocess.TimeoutExpired:
                labaz.kill()
                labaz.wait()
    seconds = time.monotonic() - start

    error = None
    results = {"passed": [], "failed": [], "skipped": []}
    if report.exists():
        results = read_report(report)
    # pytest exits with 1 for failed tests and with 5 for no tests to run.
    if not report.exists() or rc not in (0, 1):
        error = f"pytest exited with {rc}, see {args.output / 'test.log'}"
    elif rc == 1 and not results["failed"]:
        error = "pytest exited with 1 and no failed test"
    elif labaz.returncode != 0:
        error = f"labaz exited with {labaz.returncode}"

    for test in results["failed"]:
        print(f"FAILED {test}")
    excluded = int(excluded_count.read_text()) if excluded_count.exists() else 0
    print(f"\n{len(results['passed'])} passed, {len(results['failed'])} failed, "
          f"{len(results['skipped'])} skipped by the tests themselves in {seconds:.0f}s; "
          f"{excluded} excluded by {args.exclusions.name}")
    if error:
        print(error)
    print(f"logs: {args.output}")
    sys.exit(1 if results["failed"] or error else 0)


if __name__ == "__main__":
    main()
