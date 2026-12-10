# Copyright (C) 2026 The Labaz Authors
# SPDX-License-Identifier: Apache-2.0

"""Fault injection: the control path, the rules and the fuzzer."""

import http.client
import threading
import time
import urllib.parse

import pytest
import re
import requests

from conftest import free_port
from test_startup import check_bad_config

CONTROL = "/__labaz/faults"
# What the fuzzer fails requests with.
RETRYABLE = (408, 429, 500, 502, 503, 504)
INTERNAL_CODES = {"InternalError", "InternalFailure", "InternalFailureException", "InternalServerError"}
UNAVAILABLE_CODES = {"SlowDown", "SlowDownException", "ServiceUnavailable", "ServiceUnavailableException",
                     "Throttling", "ThrottlingException", "ThrottledException", "RequestThrottled",
                     "RequestThrottledException"}


class Server:
    """A labaz with every facade, each on its own port."""

    def __init__(self, run_labaz, args=()):
        self.ports = {f: free_port() for f in ("plywood", "s3", "gcs")}
        self.server = run_labaz([arg for f, p in self.ports.items() for arg in ("--facade", f"{f}:http={p}")]
                                + list(args))

    def url(self, facade="plywood") -> str:
        return f"http://127.0.0.1:{self.ports[facade]}"

    def arm(self, *rules, facade="plywood", **body) -> dict:
        if rules:
            body["rules"] = list(rules)
        r = requests.post(self.url(facade) + CONTROL, json=body)
        assert r.status_code == 200, r.text
        return r.json()

    def state(self, facade="plywood") -> dict:
        r = requests.get(self.url(facade) + CONTROL)
        assert r.status_code == 200, r.text
        return r.json()

    def disarm(self):
        r = requests.delete(self.url() + CONTROL)
        assert r.status_code == 200, r.text
        assert r.json()["rules"] == []


@pytest.fixture
def server(run_labaz) -> Server:
    return Server(run_labaz)


def put(url, bucket, key, data=b"data") -> requests.Response:
    return requests.put(f"{url}/{bucket}/{key}", data=data)


def test_state_starts_empty(server):
    state = server.state()
    assert state["rules"] == []
    assert state["fuzz"]["probability"] == 0
    assert set(state["injected"].values()) == {0}


@pytest.mark.parametrize("body, message", [
    ("not json", "not JSON"),
    ('{"rule": []}', "unknown member 'rule'"),
    ('{"rules": [{"acton": "error"}]}', "unknown member 'acton'"),
    ('{"rules": [{"action": "explode"}]}', "unknown action 'explode'"),
    ('{"rules": [{"point": "gcs-status", "action": "error"}]}', "cannot be taken at point"),
    ('{"rules": [{"point": "gcs-status"}]}', "needs held"),
    ('{"rules": [{"offset": 1}]}', "only a gcs-chunk rule takes an offset"),
    ('{"rules": [{"point": "gcs-chunk", "query": "upload_id"}]}', "only a request rule takes a query"),
    ('{"rules": [{"point": "s3-delete-key", "method": "POST"}]}', "an s3-delete-key rule takes no method"),
    ('{"rules": [{"count": 0}]}', "count must be a positive integer"),
    ('{"rules": [{"status": 99}]}', "bad status"),
    ('{"rules": [{"group": ""}]}', "group must not be empty"),
    ('{"rules": [{"action": "delay", "delay_ms": 3600001}]}', "delay_ms must be at most 3600000"),
    ('{"fuzz": {"max_per_request": 4294967296}}', "max_per_request must be from 1 to 4294967295"),
    ('{"fuzz": {"max_delay_ms": 18446744073709551615}}', "max_delay_ms must be at most 3600000"),
    ('{"fuzz": {"probability": 2}}', "probability"),
    ('{"fuzz": {"actions": "unacknowledged"}}', "cannot take action"),
    ('{"fuzz": {"actions": "ignore-range"}}', "cannot take action"),
])
def test_bad_control_requests_are_refused(server, body, message):
    r = requests.post(server.url() + CONTROL, data=body)
    assert r.status_code == 400
    assert message in r.json()["error"]
    # Nothing of a refused request is armed.
    assert server.state()["rules"] == []


def test_empty_group_is_refused(server):
    # Taken for "every rule", it would disarm the other tests sharing the server.
    server.arm({"bucket": "bkt", "group": "g", "count": None})
    r = requests.delete(server.url() + CONTROL, params={"group": ""})
    assert r.status_code == 400
    assert "group must not be empty" in r.json()["error"]
    assert len(server.state()["rules"]) == 1


def test_control_path_is_served_by_every_facade(server):
    server.arm({"bucket": "bkt", "count": None}, facade="s3")
    for facade in ("plywood", "s3", "gcs"):
        assert len(server.state(facade)["rules"]) == 1
    server.disarm()


def test_rule_fails_requests_it_matches_count_times(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    server.arm({"method": "PUT", "bucket": "bkt", "key": "k", "status": 503, "count": 2})

    # Another key, and another method on the key, are not affected.
    assert put(url, "bkt", "other").status_code == 200
    assert requests.get(f"{url}/bkt/k").status_code == 404

    for remaining in (1, None):
        r = put(url, "bkt", "k")
        assert r.status_code == 503
        assert r.json()["error"] == "injected"
        rules = server.state()["rules"]
        assert [r["remaining"] for r in rules] == ([remaining] if remaining else [])
    assert put(url, "bkt", "k").status_code == 200
    assert server.state()["injected"]["error"] == 2


def test_rule_without_count_lasts_until_disarmed(server):
    url = server.url()
    server.arm({"bucket": "bkt", "status": 500, "code": "boom", "count": None})
    for _ in range(3):
        r = requests.put(f"{url}/bkt")
        assert r.status_code == 500
        assert r.json()["error"] == "boom"
    server.disarm()
    assert requests.put(f"{url}/bkt").status_code == 200


def test_rules_match_query_parameters(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    put(url, "bkt", "k").raise_for_status()
    server.arm({"key": "k", "query": "attrs"})
    assert requests.get(f"{url}/bkt/k").status_code == 200
    assert requests.put(f"{url}/bkt/k?attrs", json={"metadata": {"a": "bkt"}}).status_code == 503


def test_rules_match_query_parameter_values(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    put(url, "bkt", "k").raise_for_status()
    server.arm({"key": "k", "query": "v=2"})
    assert requests.get(f"{url}/bkt/k").status_code == 200
    assert requests.get(f"{url}/bkt/k?v=1").status_code == 200
    assert requests.get(f"{url}/bkt/k?v=2").status_code == 503


@pytest.mark.parametrize("facade, path", [("s3", "/bkt/k"), ("gcs", "/download/storage/v1/b/bkt/o/k?alt=media")])
def test_ignore_range_answers_the_whole_object(server, facade, path):
    data = bytes(range(256)) * 4
    if facade == "s3":
        url = server.url("s3")
        requests.put(f"{url}/bkt").raise_for_status()
        requests.put(f"{url}/bkt/k", data=data).raise_for_status()
    else:
        url = server.url("gcs")
        requests.post(f"{url}/storage/v1/b?project=p", json={"name": "bkt"}).raise_for_status()
        requests.post(f"{url}/upload/storage/v1/b/bkt/o?uploadType=media&name=k", data=data).raise_for_status()
    server.arm({"facade": facade, "key": "k", "action": "ignore-range"})
    r = requests.get(url + path, headers={"Range": "bytes=10-19"})
    assert r.status_code == 200
    assert r.content == data
    assert server.state()["injected"]["ignore-range"] == 1
    r = requests.get(url + path, headers={"Range": "bytes=10-19"})
    assert r.status_code == 206
    assert r.content == data[10:20]


def test_error_after_applies_the_request(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    server.arm({"key": "k", "action": "error-after", "status": 500})
    assert put(url, "bkt", "k", b"applied").status_code == 500
    assert requests.get(f"{url}/bkt/k").content == b"applied"
    assert server.state()["injected"]["error-after"] == 1


def test_delay_holds_the_request(server):
    url = server.url()
    server.arm({"bucket": "bkt", "action": "delay", "delay_ms": 500})
    start = time.monotonic()
    assert requests.put(f"{url}/bkt").status_code == 200
    assert time.monotonic() - start >= 0.5


# Plywood sends object data chunked, S3 with a Content-Length.
@pytest.mark.parametrize("facade", ["plywood", "s3"])
@pytest.mark.parametrize("truncate_at", [0, 1000])
def test_truncate_cuts_object_data_short(server, facade, truncate_at):
    url = server.url(facade)
    requests.put(f"{url}/bkt").raise_for_status()
    data = bytes(range(256)) * 64
    put(url, "bkt", "k", data).raise_for_status()
    server.arm({"key": "k", "action": "truncate", "truncate_at": truncate_at})
    with requests.get(f"{url}/bkt/k", stream=True) as r:
        assert r.status_code == 200
        got = b""
        with pytest.raises(requests.exceptions.ChunkedEncodingError):
            # A read the cut leaves short raises, losing what it got, so
            # read in steps the cut falls between.
            for chunk in r.iter_content(100):
                got += chunk
        assert got == data[:truncate_at]
    # It is taken once.
    assert requests.get(f"{url}/bkt/k").content == data


def test_truncate_is_dropped_when_there_is_no_data(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    server.arm({"key": "k", "action": "truncate"})
    assert requests.get(f"{url}/bkt/k").status_code == 404
    data = b"x" * 100
    put(url, "bkt", "k", data).raise_for_status()
    assert requests.get(f"{url}/bkt/k").content == data


def test_truncate_is_spent_on_a_reply_without_data(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    data = b"x" * 100
    server.arm({"key": "k", "action": "truncate"})
    put(url, "bkt", "k", data).raise_for_status()
    assert requests.get(f"{url}/bkt/k").content == data
    assert server.state()["rules"] == []
    assert server.state()["injected"]["truncate"] == 0


def test_truncate_past_the_data_sends_it_whole(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    data = b"x" * 100
    put(url, "bkt", "k", data).raise_for_status()
    server.arm({"key": "k", "action": "truncate", "truncate_at": 100})
    assert requests.get(f"{url}/bkt/k").content == data
    assert server.state()["rules"] == []
    assert server.state()["injected"]["truncate"] == 0


def test_plywood_injected_error_code_follows_the_status(server):
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    server.arm({"method": "GET", "key": "k", "status": 404})
    r = requests.get(f"{url}/bkt/k")
    assert r.status_code == 404
    assert r.json()["error"] == "no_such_key"


def test_s3_renders_injected_errors(server):
    url = server.url("s3")
    requests.put(f"{url}/bkt").raise_for_status()
    server.arm({"facade": "s3", "key": "k", "status": 503, "count": None})
    r = requests.get(f"{url}/bkt/k")
    assert r.status_code == 503
    assert "<Code>SlowDown</Code>" in r.text
    assert "x-amz-request-id" in r.headers
    # A HEAD reply has no body to carry the error.
    r = requests.head(f"{url}/bkt/k")
    assert r.status_code == 503
    assert r.content == b""
    server.disarm()

    server.arm({"facade": "s3", "key": "k", "status": 500, "code": "InternalFailure"})
    r = requests.put(f"{url}/bkt/k", data=b"x")
    assert r.status_code == 500
    assert "<Code>InternalFailure</Code>" in r.text


def test_s3_sends_errors_in_200_only_where_s3_may(server):
    url = server.url("s3")
    requests.put(f"{url}/bkt").raise_for_status()
    r = requests.post(f"{url}/bkt/k?uploads")
    upload = r.text.split("<UploadId>")[1].split("</UploadId>")[0]

    requests.put(f"{url}/bkt/src", data=b"x").raise_for_status()

    server.arm({"facade": "s3", "key": "k", "status": 500, "in_200": True, "count": 3})
    # UploadPartCopy may fail in a 200 reply.
    r = requests.put(f"{url}/bkt/k?partNumber=1&uploadId={upload}", headers={"x-amz-copy-source": "bkt/src"})
    assert r.status_code == 200
    assert "<Error><Code>InternalError</Code>" in r.text
    # UploadPart and PutObject may not.
    r = requests.put(f"{url}/bkt/k?partNumber=1&uploadId={upload}", data=b"x")
    assert r.status_code == 500
    r = requests.put(f"{url}/bkt/k", data=b"x")
    assert r.status_code == 500


def test_gcs_renders_injected_errors(server):
    url = server.url("gcs")
    server.arm({"facade": "gcs", "method": "GET", "bucket": "bkt", "key": "k", "status": 429})
    r = requests.get(f"{url}/storage/v1/b/bkt/o/k")
    assert r.status_code == 429
    error = r.json()["error"]
    assert error["code"] == 429
    assert error["errors"][0]["reason"] == "rateLimitExceeded"
    assert error["errors"][0]["domain"] == "usageLimits"
    # GCS sends 502 and 504 without a JSON document.
    server.arm({"facade": "gcs", "method": "GET", "bucket": "bkt", "key": "k", "status": 502})
    r = requests.get(f"{url}/storage/v1/b/bkt/o/k")
    assert r.status_code == 502
    assert r.content == b""


def test_rules_match_the_facade(server):
    server.arm({"facade": "gcs", "bucket": "bkt", "count": None})
    assert requests.put(f"{server.url('s3')}/bkt").status_code == 200
    assert requests.put(f"{server.url()}/b2").status_code == 200


def test_fuzzer_fails_each_request_then_lets_it_through(run_labaz):
    server = Server(run_labaz, ["--fault-fuzz-probability", "1", "--fault-fuzz-max-per-request", "1",
                                "--fault-fuzz-actions", "error", "--fault-fuzz-seed", "42"])
    url = server.url()
    fuzz = server.state()["fuzz"]
    assert fuzz["probability"] == 1
    assert fuzz["seed"] == 42
    assert fuzz["actions"] == "error"

    def until_ok(func, attempts=10):
        for i in range(attempts):
            r = func()
            if r.status_code < 300:
                return i
            assert r.status_code in RETRYABLE, r.text
        pytest.fail("never succeeded")

    # One failure, then success, for each request.
    assert until_ok(lambda: requests.put(f"{url}/bkt")) == 1
    assert until_ok(lambda: put(url, "bkt", "k")) == 1
    assert until_ok(lambda: requests.get(f"{url}/bkt/k")) == 1
    assert server.state()["injected"]["error"] == 3

    # The control path turns it off.
    server.arm(fuzz={"probability": 0})
    assert requests.get(f"{url}/bkt/k").status_code == 200


def test_fuzzer_actions_follow_the_method(run_labaz):
    # Only reads can be truncated, and error-after would change nothing on
    # a read and would not be retried as it ran on a bucket's PUT: with these
    # two, only the object's PUT and DELETE fail.
    server = Server(run_labaz, ["--fault-fuzz-probability", "1", "--fault-fuzz-actions", "error-after,truncate"])
    url = server.url()
    assert requests.put(f"{url}/bkt").status_code == 200
    assert requests.put(f"{url}/bkt/k", data=b"v").status_code in RETRYABLE
    assert server.state()["injected"]["error-after"] == 1
    assert requests.head(f"{url}/bkt/k").status_code == 200
    assert server.state()["injected"]["truncate"] == 0
    # The fuzzer cuts inside the data, so a read is always cut short.
    with requests.get(f"{url}/bkt/k", stream=True) as r:
        assert r.status_code == 200
        with pytest.raises(requests.exceptions.ChunkedEncodingError):
            r.content
    assert server.state()["injected"]["truncate"] == 1

    # A retried AbortMultipartUpload would find the upload gone, while a
    # retried DeleteObject, conditional or not, succeeds as the first one did.
    url = server.url("s3")
    r = requests.post(f"{url}/bkt/m?uploads")
    assert r.status_code == 200
    upload = r.text.split("<UploadId>")[1].split("</UploadId>")[0]
    assert requests.delete(f"{url}/bkt/m?uploadId={upload}").status_code == 204
    # A retried conditional write would find what the first one wrote.
    assert requests.put(f"{url}/bkt/c", data=b"v", headers={"If-None-Match": "*"}).status_code == 200
    etag = requests.head(f"{url}/bkt/c").headers["ETag"]
    # So would a copy conditioned on its source, which the first one may have
    # replaced.
    assert requests.put(f"{url}/bkt/c", headers={"x-amz-copy-source": "/bkt/c", "x-amz-metadata-directive": "REPLACE",
                                                 "x-amz-copy-source-if-match": etag}).status_code == 200
    assert requests.delete(f"{url}/bkt/c", headers={"If-Match": etag}).status_code in RETRYABLE
    assert requests.delete(f"{url}/bkt/k").status_code in RETRYABLE
    assert server.state()["injected"]["error-after"] == 3


@pytest.mark.parametrize("args, message", [
    (["--fault-fuzz-actions", "error,answer"], "the fuzzer cannot take action 'answer'"),
    (["--fault-fuzz-probability", "1.5"], "--fault-fuzz-probability must be from 0 to 1"),
    (["--fault-fuzz-max-per-request", "0"], "--fault-fuzz-max-per-request must be positive"),
    (["--fault-fuzz-max-delay-ms", "3600001"], "--fault-fuzz-max-delay-ms must be at most 3600000"),
])
def test_bad_fuzz_options_are_refused(labaz_binary, tmp_path, args, message):
    check_bad_config(labaz_binary, ["--facade", f"plywood:http={free_port()}", *args], tmp_path, message)


def test_fuzz_off_needs_a_fixed_port(labaz_binary, tmp_path):
    check_bad_config(labaz_binary, ["--facade", "plywood:http=0,fuzz=off"], tmp_path, "fuzz=off needs a fixed port")


def test_fuzz_off_applies_to_its_own_address(run_labaz):
    # Two listeners on one port: fuzz=off on one leaves the other fuzzed.
    port = free_port()
    run_labaz(["--facade", f"plywood:http={port},address=127.0.0.1",
               "--facade", f"plywood:http={port},address=127.0.0.2,fuzz=off",
               "--fault-fuzz-probability", "1", "--fault-fuzz-actions", "error"])
    assert requests.put(f"http://127.0.0.2:{port}/bkt").status_code == 200
    assert requests.get(f"http://127.0.0.1:{port}/bkt/k").status_code in RETRYABLE


def test_fuzzer_tells_ranges_apart(run_labaz):
    # Reads of different ranges of one object are different requests, each
    # failed on its own.
    server = Server(run_labaz, ["--fault-fuzz-probability", "1", "--fault-fuzz-max-per-request", "1",
                                "--fault-fuzz-actions", "error"])
    url = server.url("s3")
    for attempt in range(2):
        if requests.put(f"{url}/bkt").status_code == 200:
            break
    for attempt in range(2):
        if requests.put(f"{url}/bkt/k", data=b"0123456789").status_code == 200:
            break
    first, second = {"Range": "bytes=0-4"}, {"Range": "bytes=5-9"}
    assert requests.get(f"{url}/bkt/k", headers=first).status_code in RETRYABLE
    assert requests.get(f"{url}/bkt/k", headers=second).status_code in RETRYABLE
    assert requests.get(f"{url}/bkt/k", headers=first).content == b"01234"
    assert requests.get(f"{url}/bkt/k", headers=second).content == b"56789"


def test_a_fault_is_taken_once_across_shards(run_labaz):
    server = Server(run_labaz, ["--smp", "4"])
    url = server.url()
    requests.put(f"{url}/bkt").raise_for_status()
    server.arm({"key": "k", "method": "PUT", "count": 5})
    statuses = []

    def worker():
        # A session each, so that the connections spread over the shards.
        s = requests.Session()
        for _ in range(4):
            statuses.append(s.put(f"{url}/bkt/k", data=b"x").status_code)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(statuses).count(503) == 5
    assert statuses.count(200) == len(statuses) - 5


# S3

def s3_client(url):
    import boto3
    import botocore
    return boto3.client("s3", endpoint_url=url, region_name="us-east-1",
                        aws_access_key_id="x", aws_secret_access_key="x",
                        config=botocore.config.Config(retries={"total_max_attempts": 1}))


def test_s3_fails_keys_of_a_delete_objects(server):
    s3 = s3_client(server.url("s3"))
    s3.create_bucket(Bucket="bkt")
    for key in ("a", "b", "c"):
        s3.put_object(Bucket="bkt", Key=key, Body=b"x")
    server.arm({"point": "s3-delete-key", "key": "b", "status": 503})
    r = s3.delete_objects(Bucket="bkt", Delete={"Objects": [{"Key": k} for k in ("a", "b", "c")]})
    assert [d["Key"] for d in r["Deleted"]] == ["a", "c"]
    assert [(e["Key"], e["Code"]) for e in r["Errors"]] == [("b", "SlowDown")]
    assert [o["Key"] for o in s3.list_objects_v2(Bucket="bkt")["Contents"]] == ["b"]


def mock_policy(server, path, policy) -> requests.Response:
    return requests.put(f"{server.url('s3')}/?Key={path}&Policy={policy}")


def complete(s3, key):
    upload = s3.create_multipart_upload(Bucket="bkt", Key=key)["UploadId"]
    part = s3.upload_part(Bucket="bkt", Key=key, UploadId=upload, PartNumber=1, Body=b"x")
    return upload, lambda: s3.complete_multipart_upload(
        Bucket="bkt", Key=key, UploadId=upload,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"]}]})


@pytest.mark.parametrize("policy, code, failures", [(1, "InternalError", 1), (3, "InternalError", None),
                                                    (2, "InvalidAction", None)])
def test_s3_mock_policies_fail_complete_multipart_upload(server, policy, code, failures):
    import botocore
    s3 = s3_client(server.url("s3"))
    s3.create_bucket(Bucket="bkt")
    assert mock_policy(server, "/bkt/k", policy).status_code == 200
    _, do_complete = complete(s3, "k")
    for _ in range(failures or 3):
        # boto3 reads the error out of the 200 reply.
        with pytest.raises(botocore.exceptions.ClientError) as e:
            do_complete()
        assert e.value.response["Error"]["Code"] == code
    if failures:
        do_complete()
        assert s3.get_object(Bucket="bkt", Key="k")["Body"].read() == b"x"


def test_s3_mock_policy_2_fails_abort_and_delete_objects(server):
    import botocore
    s3 = s3_client(server.url("s3"))
    s3.create_bucket(Bucket="bkt")
    s3.put_object(Bucket="bkt", Key="k", Body=b"x")
    assert mock_policy(server, "/bkt/k", 2).status_code == 200
    upload, _ = complete(s3, "k")
    with pytest.raises(botocore.exceptions.ClientError) as e:
        s3.abort_multipart_upload(Bucket="bkt", Key="k", UploadId=upload)
    assert e.value.response["Error"]["Code"] == "NoSuchUpload"
    r = s3.delete_objects(Bucket="bkt", Delete={"Objects": [{"Key": "k"}], "Quiet": True})
    assert [(e["Key"], e["Code"]) for e in r["Errors"]] == [("k", "AccessDenied")]


def test_s3_mock_policy_0_and_a_new_policy_replace_the_old(server):
    assert mock_policy(server, "/bkt/k", 2).status_code == 200
    assert len(server.state()["rules"]) == 3
    assert mock_policy(server, "/bkt/k", 1).status_code == 200
    assert len(server.state()["rules"]) == 2
    assert mock_policy(server, "/bkt/other", 1).status_code == 200
    assert mock_policy(server, "/bkt/k", 0).status_code == 200
    assert {r["key"] for r in server.state()["rules"]} == {"other"}


@pytest.mark.parametrize("query", ["Key=bkt/k&Policy=1", "Key=/bkt&Policy=1", "Key=/bkt/k&Policy=4",
                                   "Key=/bkt/k", "Policy=1"])
def test_s3_mock_policy_needs_a_key_and_a_policy(server, query):
    r = requests.put(f"{server.url('s3')}/?{query}")
    assert r.status_code == 400
    assert "<Code>InvalidArgument</Code>" in r.text


# GCS resumable uploads

CHUNK = 256 << 10


def start_upload(server, name) -> str:
    url = server.url("gcs")
    requests.post(f"{url}/storage/v1/b?project=p", json={"name": "bkt"}).raise_for_status()
    r = requests.post(f"{url}/upload/storage/v1/b/bkt/o?uploadType=resumable&name={name}")
    r.raise_for_status()
    return r.headers["Location"]


def send_chunk(session, data, first, total="*") -> requests.Response:
    last = first + len(data) - 1
    return requests.put(session, data=data, headers={"Content-Range": f"bytes {first}-{last}/{total}"})


def query_status(session) -> requests.Response:
    return requests.put(session, headers={"Content-Range": "bytes */*"})


def test_fuzzer_does_not_fail_a_chunk_after_storing_it(run_labaz):
    # The upload refuses a chunk it holds already, so a client that sends
    # it again would get a 400, not what the first attempt got.
    server = Server(run_labaz, ["--fault-fuzz-probability", "1", "--fault-fuzz-actions", "error-after"])
    url = server.url("gcs")
    requests.post(f"{url}/storage/v1/b?project=p", json={"name": "bkt"}).raise_for_status()
    r = requests.post(f"{url}/upload/storage/v1/b/bkt/o?uploadType=resumable&name=g")
    assert r.status_code == 200
    assert send_chunk(r.headers["Location"], b"x" * CHUNK, 0).status_code == 308
    assert server.state()["injected"]["error-after"] == 0


def test_gcs_unacknowledged_chunk_is_sent_again(server):
    session = start_upload(server, "k")
    data = bytes(range(256)) * (2 * CHUNK // 256)
    assert send_chunk(session, data[:CHUNK], 0).headers["Range"] == f"bytes=0-{CHUNK - 1}"
    server.arm({"point": "gcs-chunk", "action": "unacknowledged", "offset": CHUNK})
    # Taken at its offset only: a status query does not take it.
    assert query_status(session).headers["Range"] == f"bytes=0-{CHUNK - 1}"
    r = send_chunk(session, data[CHUNK:], CHUNK, len(data))
    assert r.status_code == 308
    assert r.headers["Range"] == f"bytes=0-{CHUNK - 1}"
    assert send_chunk(session, data[CHUNK:], CHUNK, len(data)).status_code == 200
    assert requests.get(f"{server.url('gcs')}/download/storage/v1/b/bkt/o/k?alt=media").content == data
    assert server.state()["injected"]["unacknowledged"] == 1


def test_gcs_unacknowledged_first_chunk_has_no_range(server):
    session = start_upload(server, "k")
    server.arm({"point": "gcs-chunk", "action": "unacknowledged"})
    r = send_chunk(session, b"x" * CHUNK, 0)
    assert r.status_code == 308
    assert "Range" not in r.headers


def test_gcs_unacknowledged_chunk_reports_held(server):
    # held 0 answers with no Range, so the client asks where the upload stands.
    session = start_upload(server, "k")
    data = b"x" * (2 * CHUNK)
    assert send_chunk(session, data[:CHUNK], 0).headers["Range"] == f"bytes=0-{CHUNK - 1}"
    server.arm({"point": "gcs-chunk", "action": "unacknowledged", "offset": CHUNK, "held": 0})
    r = send_chunk(session, data[CHUNK:], CHUNK, len(data))
    assert r.status_code == 308
    assert "Range" not in r.headers
    assert query_status(session).headers["Range"] == f"bytes=0-{CHUNK - 1}"


@pytest.mark.parametrize("point", ["request", "gcs-chunk"])
def test_injected_error_reads_the_body(server, point):
    # A body left unread makes the server close the connection, and a client
    # still sending it would see that instead of the error. The connection
    # staying open shows that the body was read.
    session = urllib.parse.urlsplit(start_upload(server, "k"))
    server.arm({"point": point, "facade": "gcs", "method": "PUT", "status": 400})
    conn = http.client.HTTPConnection("127.0.0.1", server.ports["gcs"])
    data = b"x" * (8 * CHUNK)
    conn.request("PUT", f"{session.path}?{session.query}", body=data,
                 headers={"Content-Range": f"bytes 0-{len(data) - 1}/*"})
    r = conn.getresponse()
    r.read()
    assert r.status == 400
    conn.request("PUT", f"{session.path}?{session.query}", headers={"Content-Range": "bytes */*"})
    assert conn.getresponse().status == 308
    conn.close()


def test_gcs_failed_chunk(server):
    session = start_upload(server, "k")
    server.arm({"point": "gcs-chunk", "count": 2})
    for _ in range(2):
        r = send_chunk(session, b"x" * 10, 0, 10)
        assert r.status_code == 400
        assert r.json()["error"]["errors"][0]["reason"] == "invalid"
    assert send_chunk(session, b"x" * 10, 0, 10).status_code == 200


def test_gcs_chunk_faults_skip_invalid_chunks(server):
    session = start_upload(server, "k")
    server.arm({"point": "gcs-chunk"})
    # Rejected for what it is, and the fault stays armed.
    r = send_chunk(session, b"x" * 10, 5, 15)
    assert r.status_code == 400
    assert "starts at 5" in r.json()["error"]["message"]
    assert len(server.state()["rules"]) == 1


def test_gcs_status_answers(server):
    session = start_upload(server, "k")
    server.arm({"point": "gcs-status", "held": CHUNK}, {"point": "gcs-status", "held": 0})
    assert query_status(session).headers["Range"] == f"bytes=0-{CHUNK - 1}"
    r = query_status(session)
    assert r.status_code == 308
    assert "Range" not in r.headers
    # Then the truth again: nothing is held.
    assert "Range" not in query_status(session).headers
    assert send_chunk(session, b"x" * 10, 0, 10).status_code == 200


def test_gcs_failed_cancel(server):
    session = start_upload(server, "k")
    server.arm({"facade": "gcs", "method": "DELETE", "query": "upload_id", "status": 403})
    assert requests.delete(session).status_code == 403
    # A cancel GCS carried out is answered with 499.
    assert requests.delete(session).status_code == 499


def test_fuzzer_sends_s3_only_statuses_s3_sends(run_labaz):
    server = Server(run_labaz, ["--fault-fuzz-probability", "1", "--fault-fuzz-max-per-request", "1",
                                "--fault-fuzz-actions", "error"])
    statuses = set()
    for i in range(64):
        r = requests.put(f"{server.url('s3')}/bkt{i:03}")
        statuses.add(r.status_code)
        code = re.search("<Code>(.*)</Code>", r.text).group(1)
        # One clients retry as they are, by the status it comes with.
        assert code in (UNAVAILABLE_CODES if r.status_code == 503 else INTERNAL_CODES), code
    assert statuses <= {500, 502, 503, 504}
    assert len(statuses) > 1


def test_fuzzer_sends_auth_errors_only_when_asked(run_labaz):
    server = Server(run_labaz, ["--fault-fuzz-probability", "1", "--fault-fuzz-max-per-request", "1",
                                "--fault-fuzz-actions", "error", "--fault-fuzz-auth"])
    assert server.state()["fuzz"]["auth"] is True
    s3 = set()
    gcs = set()
    for i in range(64):
        r = requests.put(f"{server.url('s3')}/bkt{i:03}")
        s3.add((r.status_code, re.search("<Code>(.*)</Code>", r.text).group(1)))
        r = requests.post(f"{server.url('gcs')}/storage/v1/b?project=p", json={"name": f"bkt{i:03}"})
        if r.status_code == 401:
            gcs.add((401, r.json()["error"]["errors"][0]["reason"]))
    auth = {(403, "RequestTimeTooSkewed"), (400, "RequestExpired"), (400, "ExpiredToken"), (400, "ExpiredTokenException")}
    assert s3 & auth
    # The others are still the usual ones.
    assert all(c in INTERNAL_CODES | UNAVAILABLE_CODES for st, c in s3 - auth)
    assert gcs == {(401, "authError")}


def test_fuzzer_leaves_unfuzzed_facades_alone(run_labaz):
    fuzzed, plain = free_port(), free_port()
    server = Server(run_labaz, ["--facade", f"s3:http={fuzzed}", "--facade", f"s3:http={plain},fuzz=off",
                                "--fault-fuzz-probability", "1", "--fault-fuzz-max-per-request", "1",
                                "--fault-fuzz-actions", "error"])
    # Two S3 facades over the same data: one fuzzed, one not.
    for i in range(16):
        assert requests.put(f"http://127.0.0.1:{plain}/bkt{i:03}").status_code == 200
        assert requests.put(f"http://127.0.0.1:{fuzzed}/bkt{i:03}/k", data=b"x").status_code >= 500
    # Rules still apply to the one not fuzzed.
    server.arm({"facade": "s3", "method": "GET", "status": 404, "code": "NoSuchKey"})
    assert requests.get(f"http://127.0.0.1:{plain}/bkt000/k").status_code == 404


def test_bad_facade_fuzz(labaz_binary, tmp_path):
    check_bad_config(labaz_binary, ["--facade", f"s3:http={free_port()},fuzz=maybe"], tmp_path, "fuzz must be on or off")


def test_rules_carry_a_message(server):
    url = server.url("s3")
    requests.put(f"{url}/bkt").raise_for_status()
    server.arm({"facade": "s3", "key": "k", "status": 500, "code": "InternalError", "message": "Please try again."})
    assert server.state()["rules"][0]["message"] == "Please try again."
    r = requests.get(f"{url}/bkt/k")
    assert r.status_code == 500
    assert "<Message>Please try again.</Message>" in r.text


def test_delete_a_group(server):
    server.arm({"facade": "s3", "bucket": "a", "group": "one", "count": None},
               {"facade": "s3", "bucket": "b", "group": "two", "count": None},
               {"facade": "s3", "bucket": "c", "count": None})
    r = requests.delete(server.url() + CONTROL, params={"group": "one"})
    assert r.status_code == 200, r.text
    assert [(x["bucket"], x.get("group")) for x in r.json()["rules"]] == [("b", "two"), ("c", None)]
