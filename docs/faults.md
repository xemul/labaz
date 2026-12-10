# Fault injection

Labaz can fail requests on purpose, so that a client's retries and error
handling are tested against the server that keeps its data. Faults are
armed as rules over the control path, or injected at random by the fuzzer.
Either way a fault is taken once, whichever shard the request reaches: shard
0 keeps the rules and the fuzzer's state.

A fault never breaks a connection without a reply before the status line:
Seastar's HTTP server does not let a handler do that. A `truncate` fault cuts
object data short after the reply's headers instead.

## The control path

Every facade port serves `/__labaz/faults`, unauthenticated, even where
the facade wants requests signed: anyone who can reach a port can change
what every client of the server gets. Do not publish a port to clients
you would not let do that. The path takes the place of plywood's object
`faults` in bucket `__labaz`.

| Request | Does |
|---|---|
| `GET /__labaz/faults` | Replies with the state (below) |
| `POST /__labaz/faults` | Takes `{"rules": [rule], "fuzz": {fuzz settings}}`, both optional: appends the rules, and changes the fuzz settings it names. Replies with the state |
| `DELETE /__labaz/faults` | Removes every rule, or with `?group=<g>` the rules of group `g` (an empty `g` is refused). Replies with the state |

A request with an unknown member, action or point is refused with 400 and
`{"error": "..."}`, and arms nothing.

The state is `{"rules": [...], "fuzz": {...}, "injected": {...}}`: the rules
still armed, each with the times it has left in `remaining` (`null`:
forever); the fuzz settings; and how many faults of each action were
injected since the server started. A `truncate` is counted only when it
cuts data short.

## Rules

A rule applies to the requests it matches, in the order the rules were
armed: the first rule that matches a request is taken, and is removed once
it has been taken `count` times.

| Member | Default | |
|---|---|---|
| `point` | `request` | Where the fault is injected; see below |
| `facade` | any | `plywood`, `s3` or `gcs` |
| `method` | any | `GET`, `PUT`, ... |
| `bucket`, `key` | any | The object (for GCS: the object's name in the path, or the `name` parameter of an upload) |
| `query` | any | A query parameter the request must have, such as `uploadId`, or `name=value` for one it must have with that value, such as `partNumber=2` |
| `offset` | any | `gcs-chunk`: the first byte of the chunk |
| `action` | `error` (`answer` at `gcs-status`) | What to do; see below |
| `status` | 503 (400 at `gcs-chunk`) | The error's HTTP status |
| `code` | for the status | The facade's error code: S3's `Code`, GCS's `reason`, plywood's `error`. Plywood's is `bad_request`, `no_such_key`, `precondition_failed` or `invalid_range` for 400, 404, 412 or 416, and `injected` for any other status. GCS sends 502 and 504 without a body, so no code |
| `message` | `Injected fault` | The error's message |
| `in_200` | false | S3: send the error in a 200 reply, where S3 may (CopyObject, UploadPartCopy, CompleteMultipartUpload); elsewhere it has no effect |
| `delay_ms` | 0 | `delay`: how long, at most an hour |
| `truncate_at` | 0 | `truncate`: the bytes of data to send before cutting it short. At or past the end of the data, the reply is sent whole |
| `held` | | `answer`: the bytes to report. `unacknowledged`: the bytes the 308 reports instead of what the upload held; 0 sends no `Range`, so the client has to ask |
| `count` | 1 | Times to take it; `null` is forever |
| `group` | none | A name, not empty, to remove the rule by, with the rest of its group: tests sharing a server remove their own rules only |

Points and their actions:

| Point | Is | Actions |
|---|---|---|
| `request` | Every request, once it is authenticated (S3) | `error`: answer with the error instead. `error-after`: carry the request out, then answer with the error, so the client retries what was done. `delay`: wait, then carry it out. `truncate`: carry it out, and cut the object data of its reply short, so that the client gets the headers and part of the data, then the connection closes; a reply with no object data, such as a metadata read, or with no more data than `truncate_at`, is sent whole; either way the fault is spent, but not counted. `ignore-range`: carry it out as if it had no `Range` header, so a read gets the whole object in a 200 |
| `s3-delete-key` | A key of an S3 DeleteObjects | `error`: the key gets the error in the reply, and is not deleted |
| `gcs-chunk` | A chunk of a GCS resumable upload that carries data and is valid | `error`. `unacknowledged`: drop the chunk and answer 308 with the `Range` the upload held before it, so the client sends it again |
| `gcs-status` | A GCS resumable upload status query (`Content-Range: bytes */*`) | `answer`: report `held` bytes, whatever the upload holds |

A rule matches on what its point's request carries, and is refused if it
names a member the point never has:

| Point | `facade` | `method` | `bucket`, `key` | `query` | `offset` |
|---|---|---|---|---|---|
| `request` | yes | yes | yes | yes | no |
| `s3-delete-key` | `s3` | no (the key is deleted by a POST) | the key's | no | no |
| `gcs-chunk` | `gcs` | the chunk's (`PUT`) | the upload's | no | yes |
| `gcs-status` | `gcs` | the query's (`PUT`) | the upload's | no | no |

A failed cancel of a GCS upload is a `request` rule:
`{"facade": "gcs", "method": "DELETE", "query": "upload_id", "status": 403}`.

## The fuzzer

The fuzzer fails a request it has not seen with a probability, then fails it
again, as the client retries it, between 1 and `max_per_request` times in
all, and lets the next attempt through. It tells the attempts of a request
apart from other requests by facade, method, URL and `Range`, as a client
retries a request unchanged. Each failure takes one of its actions at random, with a
status clients retry (500, 502, 503 or 504 for S3, which sends no 408 or
429; also 408 and 429 for GCS and plywood) and, for S3, one of the error
codes they retry as they are with that status (`SlowDown`, `Throttling` and
the like with 503, `InternalError` and the like with the others), sent in a
200 reply half of the times S3 may. Codes a client must act on before it
retries, `ExpiredToken`, `RequestExpired` and `RequestTimeTooSkewed`, are
left to rules, or to `auth`. Only
the `request` point's actions other than `ignore-range` can be fuzzed, and of those `error-after` is
taken only where a client that retries gets what the first attempt got: not on reads, POSTs,
PATCHes, a bucket's PUT or DELETE, a DELETE other than S3's DeleteObject (a second
AbortMultipartUpload, GCS object delete or plywood delete finds the upload, object or session
gone), a chunk of a GCS resumable upload (the upload refuses a chunk it holds), or a conditional
write (`If-None-Match`, `If-Match`, `X-Labaz-If-Generation-Match`, S3's `x-amz-copy-source-if-*`,
or GCS's `ifGenerationMatch` and the like; the retry finds what the first attempt wrote). S3's DeleteObject is taken even with
`If-Match`, as S3 answers a delete of a missing key with success either way. `truncate` is taken only on `GET`,
and cuts the data at a random point inside it, so it always cuts. It leaves alone
the requests that come in on a facade given with `fuzz=off`
(`--facade s3:http=7070,fuzz=off`), so that one server can serve a fuzzed
and an unfuzzed endpoint over the same data. A listener is told by its
address and port, so `fuzz=off` needs a fixed port, not 0.

| Option | `fuzz` member | Default | |
|---|---|---|---|
| `--fault-fuzz-probability` | `probability` | 0 | Of failing a request not seen yet; 0 turns the fuzzer off |
| `--fault-fuzz-seed` | `seed` | random | Logged at start when the fuzzer is on; setting it restarts the random sequence |
| `--fault-fuzz-max-per-request` | `max_per_request` | 2 | At least 1 |
| `--fault-fuzz-actions` | `actions` | `error,error-after,delay,truncate` | |
| `--fault-fuzz-max-delay-ms` | `max_delay_ms` | 1000 | At most an hour |
| `--fault-fuzz-auth` | `auth` | off | Also fail half the errors as a service does a request signed too long ago or with expired credentials: S3's 403 `RequestTimeTooSkewed`, 400 `RequestExpired`, `ExpiredToken` or `ExpiredTokenException`; GCS's 401 `authError`. A client survives these only if it signs again or gets new credentials before it retries, which most clients do not |

Rules are taken before the fuzzer: a request a rule fails is not fuzzed.

## ScyllaDB's S3 mock

The S3 facade also takes faults as ScyllaDB's S3 mock server
(`test/pylib/s3_server_mock.py`) does, so that the tests written against it
run against Labaz: `PUT /?Key=/<bucket>/<key>&Policy=<n>` replaces the
object's policy with policy `n`:

| Policy | Fails |
|---|---|
| 0 | Nothing |
| 1 | Once: CompleteMultipartUpload, with `InternalError` in a 200 reply; and the key in a DeleteObjects, with `InternalError` |
| 2 | Always: CompleteMultipartUpload, with `InvalidAction` in a 200 reply; AbortMultipartUpload, with 404 `NoSuchUpload`; the key in a DeleteObjects, with `AccessDenied` |
| 3 | Always, as policy 1 |

The policy is a group of rules, which the state lists with
`"group": "s3-mock:/<bucket>/<key>"`. With policy 1, each of its rules is
taken once: CompleteMultipartUpload and the key in a DeleteObjects fail once
each, where the mock failed only the first of them, as it kept one policy
per object.
