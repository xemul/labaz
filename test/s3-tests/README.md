# ceph's s3-tests

[s3-tests](https://github.com/ceph/ceph/tree/main/src/test/rgw/s3-tests) are
the S3 compatibility tests that Ceph runs against its RADOS Gateway (RGW),
written with pytest and boto3. Here they run against Labaz's s3 facade, to
check it with expectations that are not ours.

```sh
python3 -m pip install -r test/s3-tests/requirements.txt
test/s3-tests/fetch.sh /tmp/s3-tests
test/s3-tests/run.py --labaz build/dev/labaz --tests /tmp/s3-tests --output /tmp/s3-output
```

`fetch.sh` fetches the tests as of the ceph commit in [pins](pins): they are
one directory of ceph's repository, and only that is fetched.

`run.py` starts one `labaz` for all the tests, with a key for each of the
users the tests are configured with, and fails if a test fails or runs for
too long, or if `labaz` does not exit cleanly. pytest's and the server's logs
are in the output directory. Tests can be named as pytest names them, to run
only those:

```sh
test/s3-tests/run.py ... s3tests/functional/test_s3.py::test_bucket_list_empty
```

## What does not run

[exclusions.txt](exclusions.txt) lists the tests that are left out, with the
reason for each group: what Labaz answers with `501 NotImplemented`, where
[docs/s3-protocol.md](../../docs/s3-protocol.md) says it differs from S3,
what it does not have, the tests of other services and of RGW's own
behavior, and the ones that fail for what is a bug of Labaz, with the issue
that tracks it.

A change that adds to what the facade supports removes the entries it makes
pass. A test that fails for a reason not in the list is a bug to fix, not an
entry to add.

## Cleaning up after a test

The tests empty and delete their buckets around every test, with
ListObjectVersions, and some leave multipart uploads in progress behind.
Labaz has no versions, refuses to delete a bucket with an upload in progress
and cannot list uploads. So
[labaz_plugin.py](labaz_plugin.py), a pytest plugin that `run.py` loads,
lists the objects with ListObjectsV2, and aborts the uploads that the tests
started. It is also what leaves the excluded tests out.

## Moving to newer tests

Change the commit in `pins` and run the tests. `run.py` fails on an entry of
`exclusions.txt` that names a test that is gone; new tests that fail need a
reason and an entry, or a fix. boto3 is pinned in
[requirements.txt](requirements.txt), since what the tests send depends on
its defaults.
