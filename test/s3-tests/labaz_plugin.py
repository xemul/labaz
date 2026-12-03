# Copyright (C) 2026 The Labaz Authors
# SPDX-License-Identifier: Apache-2.0

"""A pytest plugin that run.py loads into s3-tests: it leaves out the tests
of exclusions.txt, and lets the tests' cleanup work on a server that has no
versions and does not list multipart uploads."""

import sys
from pathlib import Path

import botocore.client
import pytest


def pytest_addoption(parser):
    parser.addoption("--exclusions", type=Path, help="the list of tests to leave out")
    parser.addoption("--excluded-count", type=Path, help="where to write how many tests were left out")


def read_exclusions(path: Path) -> dict[str, set[str]]:
    """{test file: {test name}}, of lines `<test file> <test name>`; `#`
    starts a comment."""
    ret: dict[str, set[str]] = {}
    for n, line in enumerate(path.read_text().splitlines(), 1):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        try:
            file, name = line.split()
        except ValueError:
            raise pytest.UsageError(f"{path}:{n}: expected '<test file> <test name>'")
        ret.setdefault(file, set()).add(name)
    return ret


def pytest_collection_modifyitems(config, items):
    path = config.getoption("--exclusions")
    if path is None:
        return
    exclusions = read_exclusions(path)
    used = set()
    selected, deselected = [], []
    for item in items:
        file = Path(item.location[0]).name
        names = exclusions.get(file, ())
        # A name without its [parameters] is all of a parametrized test.
        match = next((n for n in ("*", item.name, item.originalname) if n in names), None)
        if match is None:
            selected.append(item)
        else:
            used.add((file, match))
            deselected.append(item)
    # Only a run of everything can tell an entry that names no test.
    if not config.args or config.args == ["s3tests/functional"]:
        if unused := sorted({(f, n) for f, names in exclusions.items() for n in names} - used):
            raise pytest.UsageError(f"{path} lists tests that do not exist: "
                                    + ", ".join(f"{f} {n}" for f, n in unused))
    items[:] = selected
    config.hook.pytest_deselected(items=deselected)
    if count := config.getoption("--excluded-count"):
        count.write_text(str(len(deselected)))


# The tests clean up with a fixture of their package that empties and deletes
# every bucket before and after each test. It lists a bucket's objects with
# ListObjectVersions, and Labaz has no versions, so list them as they are.
# And DeleteBucket fails while a multipart upload to the bucket is in
# progress, which the tests leave behind and Labaz cannot list: remember the
# uploads the tests start, and abort what is left of them.

uploads: dict[str, list[tuple[str, str]]] = {}
make_api_call = botocore.client.BaseClient._make_api_call


def recording_api_call(self, operation_name, api_params):
    result = make_api_call(self, operation_name, api_params)
    if operation_name == "CreateMultipartUpload":
        uploads.setdefault(api_params["Bucket"], []).append((api_params["Key"], result["UploadId"]))
    return result


def list_objects(client, bucket, batch_size):
    for key, upload_id in uploads.pop(bucket, []):
        try:
            client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        except client.exceptions.ClientError:
            pass
    kwargs = {"Bucket": bucket, "MaxKeys": batch_size}
    while True:
        listing = client.list_objects_v2(**kwargs)
        if objects := listing.get("Contents"):
            yield [{"Key": o["Key"]} for o in objects]
        if not listing["IsTruncated"]:
            return
        kwargs["ContinuationToken"] = listing["NextContinuationToken"]


def pytest_collection_finish(session):
    if functional := sys.modules.get("s3tests.functional"):
        functional.list_versions = list_objects
        botocore.client.BaseClient._make_api_call = recording_api_call
