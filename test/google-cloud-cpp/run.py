#!/usr/bin/env python3
# Copyright (C) 2026 The Labaz Authors
# SPDX-License-Identifier: Apache-2.0

"""Runs google-cloud-cpp's storage integration tests against Labaz's gcs
facade. Every test program gets a fresh server. See README.md."""

import argparse
import concurrent.futures
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import requests

READY_LINE = "labaz: ready"
PROJECT = "labaz-conformance"
# What the tests expect to exist, by the environment variable that names it.
BUCKETS = {
    "GOOGLE_CLOUD_CPP_STORAGE_TEST_BUCKET_NAME": "conformance-bucket",
    "GOOGLE_CLOUD_CPP_STORAGE_TEST_DESTINATION_BUCKET_NAME": "conformance-destination",
    "GOOGLE_CLOUD_CPP_STORAGE_TEST_FOLDER_BUCKET_NAME": "conformance-folder",
}
# Names the test fixtures refuse to start without. Labaz has none of what
# they name; the tests that use them are excluded.
NAMES = {
    "GOOGLE_CLOUD_CPP_STORAGE_TEST_REGION_ID": "us-central1",
    "GOOGLE_CLOUD_CPP_STORAGE_TEST_SERVICE_ACCOUNT": f"labaz@{PROJECT}.iam.gserviceaccount.com",
    "GOOGLE_CLOUD_CPP_STORAGE_TEST_HMAC_SERVICE_ACCOUNT": f"labaz-hmac@{PROJECT}.iam.gserviceaccount.com",
    "GOOGLE_CLOUD_CPP_STORAGE_TEST_TOPIC_NAME": f"projects/{PROJECT}/topics/labaz",
}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def read_exclusions(path: Path) -> dict[str, list[str]]:
    """{program: [gtest pattern]}, of lines `<program> <pattern>`; `#` starts
    a comment."""
    ret: dict[str, list[str]] = {}
    for n, line in enumerate(path.read_text().splitlines(), 1):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        try:
            program, pattern = line.split()
        except ValueError:
            sys.exit(f"{path}:{n}: expected '<program> <pattern>'")
        ret.setdefault(program, []).append(pattern)
    return ret


def count_tests(program: Path) -> int:
    out = subprocess.run([str(program), "--gtest_list_tests"], capture_output=True, text=True).stdout
    return sum(line.startswith("  ") for line in out.splitlines())


def make_home(d: Path) -> Path:
    """A home directory with a service account key as gcloud's default
    credentials. The library looks for credentials even when it talks to an
    emulator, and without a key file it asks the GCE metadata server, which
    is not there. Some tests unset GOOGLE_APPLICATION_CREDENTIALS, so the
    key is where the library looks next. Labaz does not check the signature."""
    home = d / "home"
    path = home / ".config" / "gcloud" / "application_default_credentials.json"
    path.parent.mkdir(parents=True)
    key = d / "key.pem"
    subprocess.run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", str(key)],
                   check=True, capture_output=True)
    path.write_text(json.dumps({
        "type": "service_account",
        "project_id": PROJECT,
        "private_key_id": "labaz",
        "private_key": key.read_text(),
        "client_email": f"labaz@{PROJECT}.iam.gserviceaccount.com",
        "client_id": "1",
        "token_uri": "http://127.0.0.1:1/token",
    }))
    return home


def start_labaz(binary: Path, workdir: Path, extra: list[str]) -> tuple[subprocess.Popen, str]:
    port = free_port()
    log_path = workdir / "labaz.log"
    with open(log_path, "w") as log:
        proc = subprocess.Popen([str(binary), "--smp", "1", "-m", "1G", "--overprovisioned",
                                 "--data-dir", str(workdir / "data"), "--facade", f"gcs:http={port}", *extra],
                                stdout=log, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 30
    while READY_LINE not in log_path.read_text(errors="replace"):
        if proc.poll() is not None or time.monotonic() > deadline:
            proc.kill()
            raise RuntimeError(f"labaz did not start, see {log_path}")
        time.sleep(0.05)
    return proc, f"http://127.0.0.1:{port}"


def run_program(args, program: Path, excluded: list[str], home: Path) -> dict:
    """Runs one test program and returns
    {"program", "passed": [...], "failed": [...], "skipped": [...], "excluded", "error"}."""
    name = program.name
    workdir = args.output / name
    workdir.mkdir(parents=True)
    result = {"program": name, "passed": [], "failed": [], "skipped": [], "excluded": 0, "error": None, "seconds": 0.0}
    labaz, url = start_labaz(args.labaz, workdir, args.labaz_arg)
    try:
        for bucket in BUCKETS.values():
            # Retried, as a --labaz-arg can turn the fault fuzzer on, which
            # fails a POST before it is carried out.
            for _ in range(10):
                r = requests.post(f"{url}/storage/v1/b", params={"project": PROJECT}, json={"name": bucket})
                if r.status_code not in (408, 429) and r.status_code < 500:
                    break
            r.raise_for_status()
        env = {
            **os.environ,
            **BUCKETS,
            **NAMES,
            "CLOUD_STORAGE_EMULATOR_ENDPOINT": url,
            "GOOGLE_CLOUD_PROJECT": PROJECT,
            "HOME": str(home),
        }
        env.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
        report = workdir / "report.json"
        cmd = [str(program), f"--gtest_output=json:{report}"]
        if excluded:
            cmd.append("--gtest_filter=-" + ":".join(excluded))
        start = time.monotonic()
        with open(workdir / "test.log", "w") as log:
            try:
                rc = subprocess.run(cmd, env=env, cwd=workdir, stdout=log, stderr=subprocess.STDOUT,
                                    timeout=args.timeout).returncode
            except subprocess.TimeoutExpired:
                rc = None
        result["seconds"] = time.monotonic() - start
        if report.exists():
            for suite in json.loads(report.read_text()).get("testsuites", []):
                for t in suite.get("testsuite", []):
                    test = f"{suite['name']}.{t['name']}"
                    if t.get("failures"):
                        result["failed"].append(test)
                    elif t.get("result") == "SKIPPED":
                        result["skipped"].append(test)
                    else:
                        result["passed"].append(test)
            result["excluded"] = count_tests(program) - sum(len(result[k]) for k in ("passed", "failed", "skipped"))
        if rc is None:
            result["error"] = f"timed out after {args.timeout}s"
        elif not report.exists():
            result["error"] = f"exited with {rc} and no report"
        elif rc != 0 and not result["failed"]:
            result["error"] = f"exited with {rc}"
    finally:
        if labaz.poll() is None:
            labaz.send_signal(signal.SIGTERM)
            try:
                labaz.wait(timeout=30)
            except subprocess.TimeoutExpired:
                labaz.kill()
                labaz.wait()
        if labaz.returncode != 0 and not result["error"]:
            result["error"] = f"labaz exited with {labaz.returncode}"
    return result


def main():
    here = Path(__file__).resolve().parent
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--labaz", type=Path, required=True, help="the labaz binary")
    p.add_argument("--tests", type=Path, required=True, help="the directory of built test programs")
    p.add_argument("--output", type=Path, required=True, help="a new directory for logs and reports")
    p.add_argument("--exclusions", type=Path, default=here / "exclusions.txt")
    p.add_argument("--timeout", type=int, default=900, help="seconds a test program may run")
    p.add_argument("--jobs", type=int, default=os.cpu_count())
    p.add_argument("--labaz-arg", action="append", default=[], help="an extra argument for labaz; can be repeated")
    p.add_argument("programs", nargs="*", help="test programs to run; all of them by default")
    args = p.parse_args()
    args.labaz = args.labaz.resolve()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)

    exclusions = read_exclusions(args.exclusions)
    programs = sorted(f for f in args.tests.resolve().iterdir()
                      if f.is_file() and os.access(f, os.X_OK) and (not args.programs or f.name in args.programs))
    if unknown := (set(exclusions) | set(args.programs)) - {f.name for f in args.tests.iterdir()}:
        sys.exit(f"no such test programs in {args.tests}: {', '.join(sorted(unknown))}")
    whole = [f for f in programs if "*" in exclusions.get(f.name, [])]
    programs = [f for f in programs if f not in whole]

    home = make_home(args.output)
    with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
        results = list(pool.map(lambda f: run_program(args, f, exclusions.get(f.name, []), home), programs))

    (args.output / "results.json").write_text(json.dumps(results, indent=1))
    bad = False
    for r in results:
        line = (f"{r['program']}: {len(r['passed'])} passed, {len(r['failed'])} failed, "
                f"{len(r['skipped'])} skipped in {r['seconds']:.0f}s")
        if r["error"]:
            line += f"; {r['error']}"
        print(line)
        for t in r["failed"]:
            print(f"    FAILED {t}")
        bad = bad or bool(r["failed"] or r["error"])
    total = {k: sum(len(r[k]) for r in results) for k in ("passed", "failed", "skipped")}
    excluded = sum(r["excluded"] for r in results) + sum(count_tests(f) for f in whole)
    print(f"\n{total['passed']} passed, {total['failed']} failed, {total['skipped']} skipped by the tests themselves; "
          f"{excluded} excluded by {args.exclusions.name}, {len(whole)} whole programs among them")
    print(f"logs: {args.output}")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
