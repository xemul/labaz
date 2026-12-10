# The S3 protocol

`--facade s3:http=<port>[,https=<port>]`

The Amazon S3 REST API, path-style (`/{bucket}/{key}`). The goal is to behave
as S3 does; this page lists what is supported so far and where Labaz differs.
A request for something that is not supported fails with
`501 NotImplemented`, rather than being served differently from S3.

## Authentication

`--s3-key <access-key>:<secret>`, which may be given several times, makes
the facade check requests' Signature Version 4 `Authorization` header
against those keys; every key may do everything. Without it, requests are
not authenticated and any client credentials work. `--s3-region <name>`
makes requests signed for another region fail with
`AuthorizationHeaderMalformed`; without it, any region goes.

- The entries of `Authorization` may be separated by commas, spaces or
  both. The signature covers the request's path and query, decoded and
  encoded again as SigV4 does, and the headers it lists.
- `Host`, `Content-MD5` and every `x-amz-*` header the request carries must
  be among the signed ones, or it fails with `AccessDenied`, as on AWS.
  `x-amz-content-sha256` is the exception: the signature covers it as the
  payload's hash whether it is listed or not.
- `x-amz-date` must be within 15 minutes of the server's clock
  (`RequestTimeTooSkewed`) and on the date of the credential.
- `x-amz-content-sha256` is required (`InvalidRequest`). With the SHA-256
  of the body, the body is checked against it as it is read
  (`XAmzContentSHA256Mismatch`); `UNSIGNED-PAYLOAD` leaves it unchecked.

| Failure | Status | Code |
|---|---|---|
| no `Authorization` header, or no valid `x-amz-date` | 403 | `AccessDenied` |
| an unknown access key | 403 | `InvalidAccessKeyId` |
| a wrong signature | 403 | `SignatureDoesNotMatch` |
| an `Authorization` that does not parse, or of a wrong region or service | 400 | `AuthorizationHeaderMalformed` |
| an authorization type other than AWS4-HMAC-SHA256 | 400 | `InvalidArgument` |

Signature Version 2, presigned URLs (of either version), `x-amz-security-token`
(temporary credentials) and aws-chunked bodies fail with `NotImplemented`.

## Errors

Errors are S3's XML documents, with S3's codes and messages:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message><Resource>/bkt/key</Resource><RequestId>0-1f</RequestId></Error>
```

Every reply has an `x-amz-request-id` header. Replies to `HEAD` have no body.

| Storage error | Status | Code |
|---|---|---|
| no such bucket | 404 | `NoSuchBucket` |
| no such key | 404 | `NoSuchKey` |
| bucket exists | 409 | `BucketAlreadyOwnedByYou` |
| bucket not empty | 409 | `BucketNotEmpty` |
| precondition failed | 412 | `PreconditionFailed` |
| no such session | 404 | `NoSuchUpload` |
| no such part | 400 | `InvalidPart` |
| invalid argument | 400 | `InvalidArgument` |
| invalid range | 416 | `InvalidRange` |
| checksum mismatch | 400 | `BadDigest` |

## Buckets

| Operation | Request | Notes |
|---|---|---|
| ListBuckets | `GET /` | `CreationDate` is the epoch: the storage does not keep it |
| CreateBucket | `PUT /{bucket}` | S3's bucket naming rules apply (`InvalidBucketName`); the `CreateBucketConfiguration` body is ignored |
| HeadBucket | `HEAD /{bucket}` | |
| DeleteBucket | `DELETE /{bucket}` | `BucketNotEmpty` also while an upload to it is in progress |
| ListObjects | `GET /{bucket}` | see below |
| ListObjectsV2 | `GET /{bucket}?list-type=2` | see below |

## Objects

| Operation | Request | Notes |
|---|---|---|
| PutObject | `PUT /{bucket}/{key}` | `x-amz-meta-*`, `x-amz-tagging` (below), checksums (below), conditions (below) |
| GetObject | `GET /{bucket}/{key}` | a single `Range: bytes=...`; an unparsable `Range` is ignored, as S3 does; conditions (below) |
| HeadObject | `HEAD /{bucket}/{key}` | the same headers as GetObject, `Range` and conditions included |
| DeleteObject | `DELETE /{bucket}/{key}` | 204, also if the key does not exist; `If-Match` (below) |
| CopyObject | `PUT /{bucket}/{key}` with `x-amz-copy-source` | see below |
| DeleteObjects | `POST /{bucket}?delete` | see below |
| GetObjectTagging | `GET /{bucket}/{key}?tagging` | see below |
| PutObjectTagging | `PUT /{bucket}/{key}?tagging` | see below |
| DeleteObjectTagging | `DELETE /{bucket}/{key}?tagging` | 204 |

GetObject and HeadObject reply with `Content-Length`, `ETag`, `Last-Modified`,
`Accept-Ranges: bytes`, `Content-Type: binary/octet-stream`, the
`x-amz-meta-*` headers and, if the object has tags, `x-amz-tagging-count`.

The `ETag` of an object is S3's: the quoted hex MD5 of its data for
PutObject, and for a multipart upload the MD5 of the parts' MD5s followed by
`-<number of parts>`, whatever the number. Objects written without MD5s
(through another facade) get an opaque ETag.

GetObject and HeadObject take the conditions `If-Match`, `If-None-Match`,
`If-Modified-Since` and `If-Unmodified-Since`, evaluated against the
version read, in HTTP's order and before the range: a failed `If-Match` or
`If-Unmodified-Since` gives `412 PreconditionFailed`, a failed
`If-None-Match` or `If-Modified-Since` gives `304 Not Modified` with the
object's `ETag` and `Last-Modified`. Entity tags may be listed, `*`, weak
(`W/`, which never matches `If-Match`) or unquoted; dates are HTTP dates in
any of HTTP's three formats, compared at the one-second resolution of
`Last-Modified`, and a date that does not parse is ignored.

PutObject, CopyObject and CompleteMultipartUpload take the conditions
`If-Match` and `If-None-Match` on the key they write, with entity tags as
above. `If-Match` on a key that does not exist gives `404 NoSuchKey`, and
otherwise, like `If-None-Match` on a key that exists, `412
PreconditionFailed` when it fails. The write is conditioned on the version
the condition held for, so a change of the key in between fails it with
`412` too. DeleteObject takes `If-Match` alike, but a key that does not
exist is deleted, as without it.

CopyObject copies an object of any bucket; a `versionId` of it fails with
`NotImplemented`. `x-amz-copy-source` is `[/]bucket/key`, URL-encoded.

- `x-amz-metadata-directive`: `COPY` (the default) keeps the source's
  `x-amz-meta-*`, ignoring the request's; `REPLACE` takes the request's.
  Copying an object onto itself (the same bucket and key) requires
  `REPLACE` (`InvalidRequest`).
- `x-amz-tagging-directive`, likewise: `COPY` keeps the source's tags,
  ignoring `x-amz-tagging`; `REPLACE` takes the request's.
- The copy is a new single upload, so its `ETag` is the MD5 of its data,
  also when the source's is a multipart one. Its checksum is of the
  `x-amz-checksum-algorithm` asked for or else the source's algorithm, and
  is `FULL_OBJECT`. The storage derives what checksums it can from the
  source's parts and reads the data for the others, so copying a multipart
  source reads it once, for its MD5.
- `x-amz-copy-source-if-match`, `-if-none-match`, `-if-modified-since` and
  `-if-unmodified-since` are evaluated against the source as GetObject's
  conditions are, but any of them failing gives `412 PreconditionFailed`.
  If the source changes after they were checked, they are checked again
  against its new version.
- `If-Match` and `If-None-Match` apply to the destination.
- The reply is a `CopyObjectResult` with `ETag`, `LastModified` and the
  checksum.

DeleteObjects deletes up to 1000 keys as DeleteObject does, so a key that
does not exist is deleted too. The request needs `Content-MD5` or an
`x-amz-checksum-<algorithm>` of its body (`InvalidRequest`), which is
verified (`BadDigest`). A body that does not parse, lists no keys or more
than 1000 fails with `MalformedXML`; a `VersionId`, `LastModifiedTime` or
`Size` of an object fails with `NotImplemented`. An object's `ETag` deletes
it only if it has that ETag, as DeleteObject's `If-Match` does. A key
that cannot be deleted (one ending with `/`, or too long) gets an `Error`
entry of its own in the `DeleteResult`, and the others are deleted still.
With `Quiet`, only the errors are listed.

An object's tags are given with `x-amz-tagging: key=value&...`
(URL-encoded) on PutObject, CreateMultipartUpload and CopyObject, read with
GetObjectTagging (`<Tagging><TagSet><Tag>...`), and replaced or removed in
place with PutObjectTagging and DeleteObjectTagging, which leave the
object's `ETag` and `Last-Modified` as they are. A new version of an object
has the tags it is made with. S3's rules apply: up to 10 tags
(`BadRequest`), keys of 1 to 128 characters and values of up to 256
(`InvalidTag`), no key twice (`InvalidTag`). A `Content-MD5` or
`x-amz-checksum-*` of a PutObjectTagging body is verified (`BadDigest`), but
not required: S3's SDKs always send one, while S3 does not ask for it. A
`versionId` fails with `NotImplemented`.

Keys are up to 1024 bytes (`KeyTooLongError`). Keys ending with `/` are not
supported and are refused with `InvalidArgument`.

## Multipart uploads

| Operation | Request | Notes |
|---|---|---|
| CreateMultipartUpload | `POST /{bucket}/{key}?uploads` | `x-amz-meta-*`, `x-amz-tagging`, `x-amz-checksum-algorithm`, `x-amz-checksum-type` (below) |
| UploadPart | `PUT /{bucket}/{key}?partNumber={n}&uploadId={id}` | part numbers 1 to 10000; checksums as for PutObject; the reply's `ETag` is the part's MD5 |
| UploadPartCopy | UploadPart's request with `x-amz-copy-source` | see below |
| CompleteMultipartUpload | `POST /{bucket}/{key}?uploadId={id}` | `If-Match`, `If-None-Match`, `x-amz-mp-object-size`, `x-amz-checksum-<algorithm>` of the whole object |
| AbortMultipartUpload | `DELETE /{bucket}/{key}?uploadId={id}` | 204 |
| ListParts | `GET /{bucket}/{key}?uploadId={id}` | `max-parts`, `part-number-marker`; a part's `LastModified` is the epoch: the storage does not keep it |

An upload id is a storage session id. CompleteMultipartUpload follows S3's
rules: the parts are listed in ascending order (`InvalidPartOrder`), exist
with the listed ETags and checksums (`InvalidPart`), and all but the last
have at least 5 MiB (`EntityTooSmall`). Parts uploaded but not listed are
dropped. Completing a completed upload again gives the same reply.

UploadPartCopy makes a part of an object of any bucket, as CopyObject
copies one (the source, its conditions, a version), or of
`x-amz-copy-source-range: bytes=first-last` of it. Both offsets are
required, and a range that is not within the source fails with
`InvalidArgument`. The part has the checksums of its upload. The reply is a
`CopyPartResult` with the part's `ETag` (its MD5), `LastModified` (the time
of the copy) and its checksum of the upload's algorithm.

## Checksums

Every object gets an MD5 (for its ETag) and, as S3 does by default, a
CRC64NVME. Its S3 checksum algorithm is the one asked for at upload, or
CRC64NVME.

- `x-amz-checksum-<algorithm>: <base64>` on PutObject, for `crc32`, `crc32c`,
  `crc64nvme`, `sha1` or `sha256`, is verified against the body and the
  checksum is kept. At most one such header is allowed.
- `x-amz-sdk-checksum-algorithm: <ALGORITHM>` makes the object keep that
  checksum.
- `Content-MD5: <base64>` is verified against the body.
- The PutObject reply has the `x-amz-checksum-<algorithm>` of the algorithm
  asked for, or of `crc64nvme` if none was, and `x-amz-checksum-type:
  FULL_OBJECT`.
- GetObject and HeadObject with `x-amz-checksum-mode: ENABLED` reply with the
  object's checksum, unless only a range is asked for.
- A multipart upload's checksum is `COMPOSITE` (the checksum of the parts'
  checksums, followed by `-<number of parts>`) for CRC32, CRC32C, SHA1 and
  SHA256, and `FULL_OBJECT` (of the whole data) for CRC64NVME. CRC32 and
  CRC32C are `FULL_OBJECT` when CreateMultipartUpload asks for it with
  `x-amz-checksum-type`; their whole-object CRC is combined from the parts'.
- A part's checksum must be of its upload's algorithm, unless the upload has
  the default one: then a part's checksum of another algorithm is verified,
  but not kept.

## Listing

ListObjects (V1) and ListObjectsV2 support `prefix`, `delimiter`
(`CommonPrefixes`), `max-keys` (up to 1000), `encoding-type=url`, and
`marker` (V1) or `start-after` and `continuation-token` (V2). Keys are listed
in byte order. Entries have `Key`, `LastModified`, `ETag`, `Size`,
`StorageClass` (`STANDARD`), and `Owner` in V1 or with `fetch-owner=true`.

## Not supported yet

- Signature Version 2, presigned URLs, temporary credentials and aws-chunked
  request bodies.
- ListMultipartUploads: the storage does not list sessions.
- Versioning and every other bucket sub-resource.
- `response-*` overrides, `partNumber` reads.
- Stored system metadata: `Content-Type`, `Cache-Control` and the like
  given on PutObject are ignored.
