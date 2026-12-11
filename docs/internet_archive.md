## Search captures

```python
from archivist import InternetArchiveCdxResult, InternetArchiveClient

with InternetArchiveClient() as client:
    captures: InternetArchiveCdxResult = client.search("https://example.com/", limit=10)

for capture in captures:
    print(capture.archive_url())
```

## Save a page

```python
from archivist import InternetArchiveClient, InternetArchiveSuccessStatus

with InternetArchiveClient() as client:
    capture: InternetArchiveSuccessStatus = client.save("https://example.com/")

print(capture.archive_url())
print(f"First archive: {capture.first_archive}")
```

Get the authenticated account's public web archive:

```python
from archivist import InternetArchiveAccount, InternetArchiveClient

account = InternetArchiveAccount("account@example.com", "password")
with InternetArchiveClient(account=account) as client:
    print(client.my_web_archive_url())
```

## Upload items

`upload()` creates an Archive.org item at
`https://archive.org/details/<identifier>`. It does not save a webpage to the
Wayback Machine. The upload form's "Page URL" is the item identifier; put an
originating URL in `metadata["source"]`.

```python
import os
from datetime import date
from pathlib import Path
from uuid import uuid4

from archivist import (
    InternetArchiveAccount,
    InternetArchiveClient,
    InternetArchiveUploadOptions,
)

account = InternetArchiveAccount(
    os.environ["INTERNET_ARCHIVE_EMAIL"],
    os.environ["INTERNET_ARCHIVE_PASSWORD"],
)
options = InternetArchiveUploadOptions(
    identifier=f"archivist-example-{uuid4().hex}",
    title="Synthetic protocol example",
    description="<p>A <b>test</b> item with Unicode: caf\u00e9.</p>",
    subjects=["software testing", "example"],
    creator="Example author",
    date=date(2026, 9, 25),
    language="eng",
    license="https://creativecommons.org/publicdomain/zero/1.0/",
    media_type="data",
    test_item=True,
    metadata={
        "source": "https://example.com/original",
        "operation": "persisted-operation-id",
        "custom_key": ["first value", "second value"],
    },
)
with InternetArchiveClient(account=account) as client:
    result = client.upload(
        [Path("example.txt"), Path("supplement.bin")],
        options,
        wait=True,
        timeout=600,
        poll_interval=5,
    )

print(result.details_url)
for file in result.files:
    print(file.name, file.size, file.transferred, file.etag)
```

The examples use `test_collection`. IA's
[item documentation](https://archive.org/developers/items.html#collections)
states that these items are removed after approximately 30 days. Use this
collection only for synthetic tests, not permanent content. Explicit removal is
still preferable when a test is finished.

Each upload example is an alternative: create a fresh `options.identifier` for
each call. Reusing the same identifier is rejected, even for an item you own.

### Authentication and sessions

Upload accepts any of these client constructor arguments:

- `api_key=InternetArchiveApiKey(access_key, secret_key)` uses LOW authentication.
- `cookies=InternetArchiveCookies(logged_in_user, logged_in_sig)` obtains upload
  credentials from the authenticated upload form.
- `account=InternetArchiveAccount(username, password)` logs in, then obtains
  upload credentials from that form. An account email can be used as `username`.

Removal requires `cookies` or `account`; an API key alone is insufficient for
`remove_items()`. Do not log cookie values, keys, passwords, or the upload form's
credential-bearing bootstrap HTML. Archivist does not load `.env` files.

Clients create sessions with retries disabled. **An injected `niquests.Session`
or `niquests.AsyncSession` MUST use `retries=0`.** Item operations reject
retry-enabled sessions during preflight, before authentication or mutation;
transport retries could otherwise replay a request. Caller-supplied sessions
remain caller-owned and must be closed by the caller.

```python
import niquests

from archivist import InternetArchiveClient

with niquests.Session(retries=0) as session:
    with InternetArchiveClient(session=session, account=account, timeout=60) as client:
        result = client.upload(["example.txt"], options)
```

### Upload options

`InternetArchiveUploadOptions` is a frozen dataclass. It defensively copies
`subjects` and repeated custom metadata values into lists. The custom metadata
mapping is read-only, but its lists and the subjects list can be edited in place.
All list values are revalidated before upload.

| Option | Required/default | Meaning |
| --- | --- | --- |
| `identifier` | Required | Exact new item identifier. Starts with an ASCII letter or digit; remaining characters are ASCII letters, digits, `_`, `.`, or `-`. No automatic renaming. |
| `title` | Required | Nonblank item title. |
| `description` | Required | Nonblank description; HTML and Unicode are preserved. |
| `subjects` | Required | Nonempty list of nonblank strings. Pass separate tags, not a comma-separated string. |
| `creator` | `None` | Creator of the content. |
| `date` | `None` | Creation/publication date as a `datetime.date`, for example `date(2026, 9, 25)`. Serialized as `YYYY-MM-DD`; strings and `datetime` timestamps are rejected. |
| `collection` | Selected from media type | Collection identifier, subject to server permissions. |
| `language` | `None` | Language value, for example `"eng"`. |
| `license` | `None` | License URL, serialized as `licenseurl`; no license is assigned by default. |
| `media_type` | `"data"` | One of `movies`, `audio`, `texts`, `software`, `image`, or `data`. |
| `test_item` | `False` | Selects `test_collection`. Cannot be combined with another explicit collection. |
| `metadata` | Empty mapping | Additional metadata, including `source`; each value is a nonblank string or nonempty list of nonblank strings. |
| `queue_derive` | `True` | `False` suppresses the derive task for the whole upload. See [Derive tasks](#derive-tasks). |
| `interactive_priority` | `True` | `False` uses IA's normal queue instead of the express queue. See [Queue priority](#queue-priority). |

Without `test_item` or an explicit collection, the defaults are:

| Media type | Collection |
| --- | --- |
| `movies` | `opensource_movies` |
| `audio` | `opensource_audio` |
| `texts` | `opensource` |
| `software` | `open_source_software` |
| `image` | `opensource_image` |
| `data` | `opensource_media` |

Text values reject Unicode surrogates and control characters, except that
`description` and custom metadata values preserve carriage returns, newlines,
and tabs. Custom keys must match `[a-z][a-z0-9_-]*`. Dedicated option names,
their aliases, and server-owned fields such as `identifier`, `uploader`,
`addeddate`, `publicdate`, `updatedate`, and `backup_location` are reserved.
Custom metadata cannot override them. Underscores are escaped as double hyphens
in header names. Each key must survive encoding and server decoding unchanged:
`custom_key` is accepted, but `custom--key` is ambiguous and rejected even when
used alone. Keys that collide after encoding are also rejected. Numbered headers
use consistent zero-padding so repeated values retain their order even when
indices reach 100 or more.

`upload(files, options, *, wait=False, timeout=300.0, poll_interval=2.0)` accepts
a single `Path`, or an iterable of local path strings, `Path` objects, or
`InternetArchiveUploadFile` objects. For one file, use
`client.upload(Path("example.txt"), options)` without wrapping the path in a list.
Bare path strings still require an iterable. `timeout` is the ingest-polling
budget after transfer, not an overall upload deadline. The client's constructor `timeout`
sets connection and read-inactivity timeouts for each request. Both timeout
values and `poll_interval` must be positive finite numbers.

### Derive tasks

IA queues a derive task for an item after a file PUT unless the request sends
`x-archive-queue-derive: 0`. Derive builds the item's derivatives, such as
thumbnails and streaming formats. It runs in IA's shared catalog queue and can
take hours for large video files.

By default, the create PUT and every file PUT except the last send
`x-archive-queue-derive: 0`, so an upload queues exactly one derive, after its
final file. With `queue_derive=False`, every PUT sends the header and the upload
queues no derive:

```python
options = InternetArchiveUploadOptions(
    identifier="example-video-2026",
    title="Example video",
    description="A large original video.",
    subjects=["example"],
    media_type="movies",
    queue_derive=False,
)
```

The item then keeps only the uploaded originals and IA's generated metadata
files. It has no derivatives, thumbnails, or streaming formats until a derive
is queued. `add_files()` takes the same setting as a keyword argument; pass the
value the item was uploaded with so recovery does not queue a derive the upload
skipped.

To derive the item later, call `queue_derive()`, described under
[Catalog tasks](#catalog-tasks):

```python
submission = client.queue_derive("example-video-2026")
```

### Queue priority

By default, every write sends `x-archive-interactive-priority: 1`, which asks
IA for its [express queue](https://archive.org/developers/ias3.html). IA
describes that queue as being for uploads that must be available as soon as
possible, such as one an interactive user is waiting on. Unattended bulk
archivers can pass `interactive_priority=False` to use the normal queue:

```python
options = InternetArchiveUploadOptions(
    identifier="example-bulk-2026",
    title="Example bulk item",
    description="Archived by a scheduled job.",
    subjects=["example"],
    interactive_priority=False,
)
```

IA warns against performing transactions on one item with mixed settings,
because doing so can reorder how the requests are applied to the item. Use one
setting for every write to an item:

- `upload()` and `upload_multipart()` read it from the options and apply it to
  the create PUT and every file, part, initiate, and completion request.
- `add_files()` and `add_file_multipart()` take it as the keyword argument
  `interactive_priority=`. Pass the value the item was uploaded with.
- A multipart resume state saves the setting. Resumed calls and
  `abort_multipart()` use the saved value and ignore the argument.

IA does not document whether the setting affects `SlowDown` throttling, so the
default keeps the express queue.

### Streams and filenames

`InternetArchiveUploadFile(source, name=None)` accepts a local path or a
readable, seekable binary stream. Paths default to their basename; streams
require an explicit destination name.

```python
from io import BytesIO

from archivist import InternetArchiveUploadFile

with BytesIO(b"skip:payload to archive") as stream:
    stream.seek(5)
    file = InternetArchiveUploadFile(stream, name="folder/payload.txt")
    with InternetArchiveClient(account=account) as client:
        result = client.upload([file], options)
    assert not stream.closed
```

Only bytes from the stream's current offset to its end are uploaded. Validation
restores that offset after inspecting the source; transfer consumes the stream
and does not promise to restore it. Archivist never closes caller-owned streams,
including on failure or async cancellation. It closes the file handles it opens
for paths. Keep sources open and unchanged for the duration of the call.
Files are streamed sequentially in chunks of at most 64 KiB. Reusing the same
stream object for multiple files is rejected; use separate streams instead.

The async client prepares sources, reads chunks, and closes owned handles in
worker threads so slow source I/O does not block the event loop. Cancellation
waits for an in-flight source operation to finish before cleanup and returning
control to the caller. It cannot interrupt a blocking source operation, but
unrelated coroutines remain able to run during that wait.

The complete batch is validated before authentication or mutation. Client-side
restrictions are conservative safety checks, not claims about every filename
the server accepts:

- Names must be nonblank item-relative paths. Forward-slash subdirectories and
  Unicode are allowed; absolute paths, Windows drives, backslashes, empty path
  components, `.` and `..` components, controls, and surrogates are rejected.
- Duplicate destination names are rejected.
- Zero remaining bytes are rejected, matching the deployed upload form's
  zero-byte-file restriction.
- Exact root-level names `<identifier>_meta.xml`, `<identifier>_files.xml`,
  `<identifier>_dc.xml`, `<identifier>_meta.sqlite`, and
  `<identifier>_archive.torrent` are reserved for generated item files.

IA's help guide recommends simple ASCII names, but live protocol checks verified
a Unicode filename. The client does not invent identifier-length, file-size,
total-size, or file-count caps from published recommendations. Server capacity,
permissions, and quota limits still apply and can reject a request.

### Creation and failures

Availability lookup is advisory. Before any file transfer, Archivist performs a
standalone, zero-body bucket PUT with item metadata and without auto-create or
ignore-preexisting headers. Live verification confirmed that a duplicate bucket
PUT returns HTTP 409 `BucketAlreadyExists` before the item becomes visible in
the Metadata API, leaving the original metadata unchanged. File uploads start
only after the creation response is accepted.

The client does not append files to an existing item, silently rename an
identifier, retry a mutation, follow mutation redirects, or automatically delete
a partially uploaded item. Redirect responses are errors, not permission to
forward credentials or replay file bodies elsewhere.

Local validation and advisory availability failures can raise `InvalidOptionError`;
authentication and other pre-creation failures can raise service errors directly.
Service failures once bucket creation starts raise `InternetArchiveUploadError`:

```python
from archivist import InternetArchiveUploadError

with InternetArchiveClient(account=account) as client:
    try:
        result = client.upload(["example.txt"], options, wait=True)
    except InternetArchiveUploadError as error:
        print(error.result.identifier)
        print(error.failed_file)
        print(type(error.cause).__name__, error.cause.status_code)
        for file in error.result.files:
            print(file.name, file.transferred)
        raise
```

`error.result` retains all prepared file outcomes. `error.cause` is the underlying
service error, such as a rate limit, network failure, or polling timeout.
`error.failed_file` names the failing transfer, or is `None` for creation or
polling failures. `transferred=True` records an acknowledged transfer, not
finished server processing. `False` means no successful acknowledgement; the
file may have failed or not been attempted.

A lost response can leave creation or transfer outcome unknown even when the
server accepted the request. There is no confirmed-creation flag on the partial
result. Do not treat `error.result.identifier` as proof of ownership, retry the
upload blindly, or remove that identifier automatically. Resolve uncertainty
with read-only checks, for example a unique `source` marker supplied by this
operation. A creation conflict must never trigger cleanup of a preexisting item.
A later file-transfer conflict does not rule out creation by this operation;
cleanup still requires independent ownership proof.

### Failure diagnostics

Inspect the service exception directly for preflight/login failures. For
`InternetArchiveUploadError`, `InternetArchiveRecoveryError`, or
`InternetArchiveRecoveryDeferredError`, inspect `error.cause`:

```python
from archivist import InternetArchiveRecoveryError, InternetArchiveUploadError

try:
    result = client.upload(["example.txt"], options)
except (InternetArchiveUploadError, InternetArchiveRecoveryError) as error:
    cause = error.cause
    print(cause.status_code, cause.service_code, cause.service_message)
    print(cause.service_resource)
    print(cause.request_id, cause.request_phase)
    print(cause.retry_after, cause.retry_after_raw)
    print(error.failed_file, error.result.files)
    raise
```

The sync and async clients use these phase strings:

| Phase | Request |
| --- | --- |
| `csrf` | Public CSRF token lookup. |
| `login` | Account login. |
| `upload-key` | Authenticated uploader credential lookup. |
| `identifier-check` | Advisory identifier availability query. |
| `item-create` | Standalone create-only bucket PUT. |
| `file-upload` | Original-file PUT during upload, recovery, or `transfer_missing_file()`. |
| `item-metadata` | Metadata API lookup, including the `transfer_missing_file()` read. |
| `identity` | Authenticated `whoami` lookup, including the `transfer_missing_file()` read. |
| `upload-limit` | IAS3 `check_limit` query. |
| `multipart-initiate` | Multipart upload initiation. |
| `multipart-part` | One multipart part PUT. |
| `multipart-list` | Multipart `ListParts` read on resume. |
| `multipart-complete` | Multipart completion. |
| `multipart-abort` | Explicit multipart abort. |
| `multipart-evidence` | Tasks API read confirming a completion. |
| `task-summary` | Tasks API account summary. |
| `task-submit-check` | Tasks API read for a pending derive before submitting. |
| `task-submit` | Tasks API derive submission. |
| `task-status` | Tasks API lookup of one task. |
| `request` | Other requests, including uploader catalog polling. |

Request phases describe transport steps. Recovery wrapper `.phase` retains the
existing `InternetArchiveRecoveryPhase` state-machine value. A network failure
before a usable response has `status_code=None` and does not inherit status or
headers from an earlier successful request.

Every Internet Archive request uses one rate-limit rule. HTTP 429, and HTTP 503
with a `SlowDown` code or a `Retry-After` header, raise `RateLimitError`. A 503
with neither raises `InvalidServiceResponseError`. In both cases the error keeps
`status_code`, `service_code`, `service_message`, `service_resource`,
`request_id`, `request_phase`, and any `retry_after`, so callers that branch on those fields
keep working. Before 1.6.0, a 503 `SlowDown` raised
`InvalidServiceResponseError` outside the task methods.

Internet Archive can also refuse content it considers spam with HTTP 503, which
otherwise looks like throttling. A 503 whose `service_message` or
`service_resource` contains `appears to be spam`, in any case, raises
`SpamRejectionError`. It subclasses `RateLimitError`, so catch it first. Retrying
the same request unchanged will not help; stop and review the item's metadata and
files, or contact Internet Archive. Uploads expose it as `error.cause`:

```python
from archivist import InternetArchiveUploadError, SpamRejectionError

try:
    result = client.upload(["example.txt"], options)
except InternetArchiveUploadError as error:
    if isinstance(error.cause, SpamRejectionError):
        print("Refused as spam:", error.cause.service_resource)
    raise
```

S3 codes such as `SlowDown`, `ServiceUnavailable`,
and unrecognized future codes remain strings. The library does not infer an
application retry policy from a code or replay a create/file PUT. HTTP 200 with
an unexpected acknowledgement body remains a failure and now retains its
diagnostics.

Login classification corrections: generic HTML HTTP 400, malformed login
acknowledgements, and failures obtaining the public CSRF token raise
`InvalidServiceResponseError`, rather than implying a bad password. Explicit
JSON `success: false` on login, or HTTP 401/403 on login, still raises
`AuthenticationError`. An HTTP 400 JSON reply needs explicit rejection to be
classified as authentication failure. Authentication error messages no longer
require callers to extract a server explanation from exception text; use
`service_message` when supplied.

Metadata HTTP 5xx now raises `InvalidServiceResponseError`, wrapped by
`InternetArchiveRecoveryError` during recovery, rather than treating the failed
HTTP request as a valid unavailable-item snapshot. Valid unavailable/restricted
metadata snapshots retain their existing item and recovery semantics.

[The common diagnostic contract](core.md#service-error-diagnostics) specifies
field types, parser limits, redaction, and header allowlisting. The sanitized
fixture `tests/fixtures/internet_archive/s3_slow_down.xml` comes from the
[documented IAS3 error simulation](https://archive.org/developers/ias3.html#dealing-with-api-errors):
a public GET with `x-archive-simulate-error:SlowDown` returned HTTP 503 on
2026-10-12. Its request ID was replaced with `fixture-request-id`. The response
used XML `RequestId`; no Archive-specific request-ID header was observed or
added to the allowlist. `x-amz-request-id` is the standard S3 header fallback.
Normal tests use local fixtures only.

### Check upload limits

`upload_limit(identifier)` asks IAS3 whether its task queue can take more
writes for an item, using the
[documented `check_limit` query](https://archive.org/developers/ias3.html#use-limits).
It makes no changes on the server.

```python
reading = client.upload_limit("example-item")
if reading.over_limit:
    print("defer:", reading.limit_reason, dict(reading.counters))
```

`InternetArchiveUploadLimit` has three fields:

| Field | Type | Meaning |
| --- | --- | --- |
| `over_limit` | `bool \| None` | `True` when writes are likely to get HTTP 503 SlowDown, `False` when the queue is ready, `None` when the field is absent or not an integer. |
| `limit_reason` | `str \| None` | The sanitized `detail.limit_reason`; empty becomes `None`. |
| `counters` | `Mapping[str, int]` | Every integer field in `detail`, read-only and uninterpreted. |

IAS3 documents `detail` as internal and subject to change, so treat `counters`
as diagnostics rather than a stable schema.

The S3 access key is resolved and cached as it is for `upload()`, so account
and cookie clients make one uploader-page request on first use. The check sends
that access key as a query value, with no `Authorization` header, session
cookies, or redirects, and caps its timeout at 15 seconds. HTTP failures,
unreadable bodies, and network errors raise the usual classified errors with
`request_phase="upload-limit"`.

The client does not decide policy. The application chooses whether
`over_limit=True` defers writes, and how to treat `over_limit=None` or a failed
check.

### Catalog tasks

The [Tasks API](https://archive.org/developers/tasks.html) methods read the
account's catalog backlog, queue derives, and report task state. They send the
same LOW key pair that uploads use, resolved and cached the same way, with no
session cookies and no redirects.

`upload_limit()` doesn't count catalog tasks. On 2026-11-25, `check_limit`
reported `accesskey_tasks_queued: 0` and `over_limit: 0` while the account had
423 queued `derive.php` tasks, and IA rejected item creation with
`503 SlowDown`. `task_summary()` reports that backlog:

```python
summary = client.task_summary()
print(summary.queued, summary.running, summary.error, summary.paused)
print(summary.outstanding)  # queued + running
```

The summary covers only your account's tasks. Tasks API listings filtered by
item also return a `summary`, but those counts cover only the filter, so
`task_summary()` sends an unfiltered query.

`queue_derive()` submits one `derive.php` task. It first lists the item's live
derive tasks; when one is queued, running or paused, it returns that task with
`already_pending=True` and posts nothing. Paused derives are usually held by IA
staff, so no second derive is queued beside them. A failed derive is not
pending, and a new derive is submitted; check `task_status()` first if you
want to decide whether to retry it. The check only sees derives submitted
by your own account, so a derive another account queued on the item is not
detected. The post itself is sent once and is never retried.

```python
submission = client.queue_derive(
    "example-video-2026",
    priority=-5,  # -10 to 10, sent only when given
    args={"remove_derived": "*.mp4"},
)
print(submission.task_id, submission.already_pending, submission.log_url)
```

Only `derive.php` can be submitted. Neither a parameter nor `args` selects
another catalog command.

`task_status()` looks a task up in both the live catalog and the finished
history:

```python
status = client.task_status(submission.task_id)
print(status.state, status.submitted_at, status.server)
```

| `wait_admin` | `InternetArchiveTaskState` |
| --- | --- |
| `0` | `QUEUED` |
| `1` | `RUNNING` |
| `2` | `ERROR` |
| `9` | `PAUSED` |
| history row | `FINISHED` |
| anything else | `UNKNOWN`, with the value in `raw_state` |

A task ID that matches no row raises `InternetArchiveTaskNotFoundError`.
`submitted_at` is UTC. IA reports no finish time, so `finished_at` is always
`None`; a history row is what marks a task `FINISHED`. History rows carry an
integer `finished` value, exposed as `finished_marker`. It is opaque and is not
a Unix timestamp.

Reads cap their timeout at 15 seconds; the submission uses the client timeout.
Every method requires `success: true` and real integers, not booleans or numeric
strings. A refused request raises `InvalidServiceResponseError` with IA's
redacted `error` text in `service_message`. HTTP 401 and 403 raise
`AuthenticationError`, and HTTP 429 or 503 `SlowDown` raise `RateLimitError`
with any `Retry-After`. Errors carry the `task-*` request phases listed under
[Failure diagnostics](#failure-diagnostics).

### Recover interrupted file transfers

`upload()` remains create-only. Use `get_item()` for a read-only snapshot and
`add_files()` only after an interrupted upload has left an item owned by the
same LOW key account. Persist the identifier, source marker, operation marker,
and intended files before the first upload attempt. The marker must already be
part of the initial item metadata; recovery never writes metadata.

```python
from pathlib import Path

from archivist import (
    InternetArchiveFileDisposition,
    InternetArchiveRecoveryDeferredError,
)

expected = {
    "source": options.metadata["source"],
    "operation": options.metadata["operation"],
}

with InternetArchiveClient(account=account) as client:
    snapshot = client.get_item(options.identifier)
    print(snapshot.availability, [file.name for file in snapshot.original_files])

    try:
        recovered = client.add_files(
            options.identifier,
            [Path("example.txt"), Path("supplement.bin")],
            expected_metadata=expected,
            wait=True,
            timeout=600,
            poll_interval=5,
        )
    except InternetArchiveRecoveryDeferredError as error:
        for file in error.result.files:
            print(file.name, file.disposition)
        raise  # Retry only after another read-only reconciliation.

for file in recovered.files:
    if file.disposition is InternetArchiveFileDisposition.TRANSFERRED:
        print("acknowledged by this call", file.name, file.etag)
```

`expected_metadata` is required and nonempty. Scalar and repeated values must
match the complete stored value. The client does not trim values, treat a list
member as the whole value, or normalize URLs. The account identity returned by
`services/user.php?op=whoami` for the pinned LOW key pair must exactly match
`metadata.uploader`. Configured account text, cookies, and general write access
do not substitute for that check. Recovery requests do not inherit session
cookies, authentication, headers, or hooks.

Before any PUT, Archivist hashes every prepared source from its current offset
with bounded reads and restores the offset. It then checks the complete batch.
An existing filename matches only when its size, MD5, and SHA-1 all match the
prepared source. A conflict prevents every PUT in that pass. Missing checksums,
an incomplete listing, pending ingest, unknown task states, server
unavailability, and unresolved visibility produce a
`InternetArchiveRecoveryDeferredError` when `wait=False`. Task errors and
ownership, provenance, or checksum conflicts require operator action.

With `wait=True`, those temporary states are polled using reads only. One
monotonic deadline covers readiness checks, checks between files, ingest, and
final checksum verification. The synchronous deadline has the same limitation
as upload polling: a response that continuously sends data can exceed the
remaining wall-clock budget. Keep each source open, at the same starting
position, and byte-for-byte unchanged until the call returns.

Only missing paths are PUT. By default, the last missing file queues a derive
task; pass `queue_derive=False` to suppress it on every PUT, as described in
[Derive tasks](#derive-tasks). Every recovery PUT also sends
`x-archive-interactive-priority: 1` unless you pass
`interactive_priority=False`; pass the value the item was uploaded with, as
described in [Queue priority](#queue-priority). Recovery does not check
identifier availability, create a bucket, mutate metadata, remove files, roll
back acknowledged files, submit tasks, follow redirects, or retry a mutation. A
lost PUT response marks that file `uncertain` and stops the call. Its ETag, when present, records only a
transfer acknowledgement. Reconcile with a new `get_item()` call before any
further mutation after a network failure, cancellation, process interruption,
or keyboard interrupt.

Run one writer for an item across processes, restarts, manual edits, and other
tools. Metadata can change between a read and a PUT, and the reviewed IAS3
interface does not provide an atomic conditional no-overwrite guarantee.

### Transfer one missing file

`transfer_missing_file()` is the narrow alternative to `add_files()` for callers
that already hold acknowledged local facts about one original: the item's
provenance metadata and the file's exact byte count. It sends one guarded PUT
and returns. It does not hash the source, wait for readiness, poll, verify
checksums, or hold back the derive task.

```python
from pathlib import Path

from archivist import (
    InternetArchiveRecoveryConflictError,
    InternetArchiveRecoveryDeferredError,
    InternetArchiveRecoveryReason,
    InternetArchiveUploadError,
    InternetArchiveUploadFile,
)

source = Path("example.txt")
try:
    result = client.transfer_missing_file(
        options.identifier,
        InternetArchiveUploadFile(source),
        expected_metadata={
            "source": options.metadata["source"],
            "operation": options.metadata["operation"],
        },
        expected_size=source.stat().st_size,
    )
except InternetArchiveRecoveryDeferredError as error:
    if error.reason is InternetArchiveRecoveryReason.SLOT_OCCUPIED:
        ...  # The name is taken; compare it with get_item() yourself.
    raise  # Otherwise retry later, after another read.
except InternetArchiveRecoveryConflictError as error:
    print(error.reason)  # Needs operator action; do not retry.
    raise
except InternetArchiveUploadError as error:
    print(error.failed_file, error.cause.retry_after)
    raise  # The PUT may have landed; read the item before retrying.

print(result.files[0].etag)
```

The call runs these steps in order and stops at the first refusal:

1. `expected_metadata` must be a nonempty mapping with nonempty keys and
   values. Wrong types raise `InvalidOptionError`; an empty mapping, key, or
   value is a conflict (`provenance_missing`).
2. `expected_size` must be positive and equal the prepared size of the source
   from its current position (`size_changed`).
3. `GET services/user.php?op=whoami` resolves the caller identity of the pinned
   LOW key pair.
4. `GET metadata/<identifier>?extended_err=1` reads the item.
5. Missing item metadata or `uploader` is deferred (`metadata_unresolved`).
6. An uploader other than the caller is a conflict (`ownership_mismatch`). Any
   `expected_metadata` value that differs from the stored value is a conflict
   (`provenance_missing`); a stored one-element list matches its scalar.
7. `has_redrow`, `is_dark`, or `nodownload` is a conflict (`item_restricted`).
8. Any existing file with the same name is deferred (`slot_occupied`). Its
   contents are not compared.
9. An incomplete listing, unavailable servers, or availability other than
   `available` is deferred (`listing_not_authoritative`).
10. `PUT s3/<identifier>/<name>` with `Content-Type: application/octet-stream`,
    `Content-Length`, and `If-None-Match: *`. `x-archive-interactive-priority: 1`
    is sent unless `interactive_priority=False`; `x-archive-queue-derive: 0` is
    sent only with `queue_derive=False`. The PUT is sent once, through the
    session adapter mounted for its URL, so a caller's bandwidth-limiting
    adapter still paces the body.
11. Anything but HTTP 200 with an empty body fails. A 2xx response that is not
    an empty 200 raises `InvalidServiceResponseError` with the message
    `file transfer was not acknowledged`. Error statuses keep their usual
    classification, such as `RateLimitError` with `retry_after` for 503
    `SlowDown`. Either way the error is wrapped in `InternetArchiveUploadError`
    with `failed_file` set.
12. Success returns `InternetArchiveUploadResult` with one file result,
    `transferred=True`, and the response `ETag`.

`InternetArchiveRecoveryDeferredError` and the new
`InternetArchiveRecoveryConflictError` both subclass
`InternetArchiveRecoveryError` and are raised before any write. Branch on their
`reason`, an `InternetArchiveRecoveryReason`, rather than on message text. Their
`result.files` is empty because nothing was hashed or transferred. A deferral
may clear on its own; a conflict needs a person to look at the item. Failures
reading identity or metadata raise the underlying `ServiceError` unwrapped, with
`request_phase` `identity` or `item-metadata`.

`parse_retry_after` is exported from `archivist` for callers that read
`Retry-After` from their own responses. Given a header mapping, it returns the
parsed value (seconds as a `float`, or an aware UTC `datetime`) and the raw
header text.

### Resumable multipart uploads

`upload()` and `add_files()` send each file as one PUT, so a dropped connection
loses the whole transfer. For large files, `upload_multipart()` and
`add_file_multipart()` send one file in parts using IAS3's S3-style multipart
protocol. A failure costs at most one part, and the call can resume from a
saved state.

```python
import json
from pathlib import Path

from archivist import InternetArchiveMultipartError, InternetArchiveMultipartState

state_file = Path("upload-state.json")


def persist(state: InternetArchiveMultipartState) -> None:
    state_file.write_text(json.dumps(state.to_dict()))


saved = (
    InternetArchiveMultipartState.from_dict(json.loads(state_file.read_text()))
    if state_file.exists()
    else None
)
with InternetArchiveClient(account=account) as client:
    try:
        result = client.upload_multipart(
            Path("original.mp4"), options, state=saved, on_state=persist, wait=True
        )
    except InternetArchiveMultipartError as error:
        print(error.state, error.uncertain, error.cause.request_phase)
        raise
print(result.verified)
```

- `upload_multipart(file, options, ...)` claims a new identifier with the same
  create-only bucket PUT as `upload()`, then waits, within `timeout`, for IAS3 to
  stop answering `NoSuchBucket` before initiating. It never uses
  `x-archive-auto-make-bucket`, which live probing showed is not create-only.
- `add_file_multipart(identifier, file, *, expected_metadata, ...)` targets an
  existing item and applies the `add_files()` ownership, provenance, and
  checksum checks first. If the exact file is already present, it returns a
  verified result with `state=None` and uploads nothing.

`on_state` receives a new `InternetArchiveMultipartState` after the upload is
initiated, after every acknowledged part, before completion is sent, and after
it is accepted. Persist each one before returning; the call does not continue
until `on_state` returns. The async client awaits `on_state` when it returns an
awaitable. `to_dict()` and `from_dict()` convert a state to and from JSON-safe
values; `from_dict()` validates every field.

Pass the latest saved state as `state=` to resume, with the same identifier,
file name, and unchanged source. The source is hashed again before any request,
and a changed size, MD5, or SHA-1 raises `InvalidOptionError`. A resumed call
skips ownership checks and item creation, because the saved upload ID already
identifies the upload. It reads `ListParts` and keeps only parts whose ETag and
size match the local MD5 of that byte range. That includes a part IAS3 stored
after its acknowledgement was lost. Every other part is sent again, and
acknowledged parts are never resent. `part_size` applies only to new uploads;
a resumed upload keeps its saved part size.

Completion needs care because IAS3 does not make a repeated completion
idempotent: the second attempt returns `NoSuchUpload`, as an abort or expiry
would. The client never resends a completion within one call. A failed
completion leaves `state.phase` as `completing`, and resuming from that state
checks `ListParts` first:

- If the upload is still open, completion did not take effect, so the call
  sends it again.
- If the upload ID is gone, the call looks for evidence: the final file in item
  metadata with the source's size and MD5 (`verified=True`), or a
  non-failed `s3-put-complete-multipart` task for that upload ID in the
  authenticated Tasks API (`verified=False`). With neither, it raises
  `InternetArchiveMultipartError` with `uncertain=True` and uploads nothing.
  Decide from your own records whether to start a new upload.

IAS3 acknowledges completion within a second, but assembles the file later in
a separate task. With `wait=True`, the call polls item metadata until the file
shows the source's size and MD5, within `timeout`. A listed file with a
different size or checksum raises an error. Keep local sources until the file
is verified, not merely until completion is acknowledged. `timeout` bounds only
the waits before the first part and after completion; part transfers are
bounded by the client's per-request timeout.

`abort_multipart(state)` deletes an open upload's parts. The client never aborts
on its own. Aborting a completed, aborted, or expired upload fails with
`NoSuchUpload`.

IAS3 behavior probed live on 2026-11-09, which the client relies on:

- Every part PUT, including a resent part, queues its own `s3-put` catalog
  task. The initiate, the completion, and an abort each queue one more. A file
  in N parts therefore queues about N+2 tasks where a single PUT queues one, so
  `SlowDown` throttling makes large parts preferable. The default `part_size`
  is 512 MiB.
- `x-archive-queue-derive` takes effect only on the completion request, so the
  derive choice (`options.queue_derive`, or `queue_derive=` for
  `add_file_multipart()`) is saved in the state and sent on completion.
- IAS3 accepted 1 MiB non-final parts, so the client enforces no minimum part
  size. It caps parts at 5 GiB, Amazon S3's limit, because IA's own limit is
  undocumented. It also caps uploads at 1000 parts, the size of one
  `ListParts` page, because IA's paging was not verified.
- While an upload is open, its parts appear in item metadata as
  `__ia_spool/<upload ID>_<NNNNN>_ias3_part.bin` files reported as originals.
  `get_item()` classifies them as `InternetArchiveItemFileSource.SPOOL`, so
  `original_files` excludes them. File names under `__ia_spool/` are rejected
  for multipart uploads. The extra tasks keep an item's tasks pending, so
  `add_files()` on the same item defers until the upload finishes.

Every multipart mutation, including an abort, uses the upload's saved
`interactive_priority` setting, as described in
[Queue priority](#queue-priority). Requests follow the identity-isolated recovery transport: the LOW
key pair only, no session cookies, no redirects, and no retries. Service failures
raise `InternetArchiveMultipartError` with the latest `state` (or `None` before
an upload ID exists), `cause`, and `uncertain`. HTTP 503 `SlowDown` makes
`cause` a `RateLimitError` that keeps its `service_code` and `retry_after`, as
for `upload()`.

If item creation succeeded but initiation never did, there is no state to
resume. Calling `upload_multipart()` again then fails with HTTP 409; continue
with `add_file_multipart()` and the item's provenance metadata instead.

### Ingest polling

With `wait=False`, the result records file transfers and has
`processing_complete=False`. With `wait=True`, the client polls
`/upload/app/upload_api.php?name=catalogRows&identifier=<identifier>` until no
`archive.php` ingest task remains, subject to the polling budget. It does not use
the legacy `/catalog_status.php` XML helper. Failed task states and malformed
responses are surfaced as errors.

The synchronous client checks its polling budget between requests and caps
each request's connection and read-inactivity timeouts by the remaining budget.
An in-flight request can exceed that budget while the server continues sending
data; this is not a hard wall-clock cutoff. The async client also applies an
`asyncio.timeout` deadline, which can interrupt awaited network work. Neither
polling deadline covers the preceding file transfers.

`processing_complete=True` does not promise completed derivatives, search
indexing, or public availability. Metadata and downloads can lag behind transfer
acceptance; verify them separately when the application requires those states.

## Remove items

```python
with InternetArchiveClient(account=account) as client:
    removals = client.remove_items(
        [result.identifier],
        comment="Finished synthetic upload example",
    )
for removal in removals:
    print(removal.identifier, removal.accepted, removal.task_id)
```

`remove_items(identifiers, *, comment="Removed with Archivist")` requires a
nonempty iterable of unique identifiers, not one comma-separated string, and a
nonblank comment. Supply only identifiers you intend to remove and are allowed
to manage. It submits the library's `/manage/` `make_dark` operation, not
individual-file deletion or My Web Archive removal.

Each `InternetArchiveRemovalResult` reports `identifier`, `accepted`, and an
optional `task_id`. Acceptance requires an explicit per-item acknowledgement in
the HTML response; HTTP 200 alone is insufficient. In a partially acknowledged
batch, unacknowledged items have `accepted=False`; this is not proof that the
server did nothing. Missing or malformed acknowledgements can raise an error.
Do not resubmit an ambiguous removal automatically.

An accepted task can wait behind other item processing. To confirm darkness,
poll `https://archive.org/metadata/<identifier>` separately for `is_dark: true`;
an empty object alone is not confirmation. Making an item dark removes public
access and is not a promise of permanent erasure. `remove_items()` returns queue
acceptance without waiting for that final state.

## Async item operations

The async client has the same options, results, ownership rules, and errors:

```python
from pathlib import Path

from archivist import AsyncInternetArchiveClient, InternetArchiveUploadFile


async def upload_example() -> None:
    async with AsyncInternetArchiveClient(account=account) as client:
        if (await client.upload_limit(options.identifier)).over_limit:
            return
        result = await client.upload(["example.txt"], options, wait=True)
        snapshot = await client.get_item(options.identifier)
        recovered = await client.add_files(
            options.identifier,
            ["example.txt"],
            expected_metadata={
                "source": options.metadata["source"],
                "operation": options.metadata["operation"],
            },
            wait=True,
        )
        print(snapshot.availability, recovered.verification_complete)
        supplement = Path("supplement.bin")
        transferred = await client.transfer_missing_file(
            options.identifier,
            InternetArchiveUploadFile(supplement),
            expected_metadata={"operation": options.metadata["operation"]},
            expected_size=supplement.stat().st_size,
        )
        print(transferred.files[0].etag)
        removals = await client.remove_items([result.identifier])
        print(removals[0].accepted)
```

## Live mutation tests

Normal tests do not load `.env` or contact Archive.org. Item lifecycle tests
require **both** `ARCHIVIST_RUN_LIVE=1` and `ARCHIVIST_RUN_LIVE_MUTATIONS=1`, plus
`INTERNET_ARCHIVE_EMAIL` and `INTERNET_ARCHIVE_PASSWORD` in the environment.
They cover single- and multi-file uploads with both clients, verify metadata and
downloaded bytes, and interrupt and resume a three-part multipart upload
(`tests/live/test_multipart.py`), then verify the unique `source` marker before requesting
removal and polling for darkness. Ownership recovery also runs after upload
failures, cancellation, and keyboard interruption. Cleanup is shielded from
cancellation and bounded to 65 minutes, including up to 60 minutes waiting for
darkness. Cleanup failures add sanitized notes with the identifier to the
original exception instead of replacing it. Without an original exception, a
cleanup failure fails the test. Unconfirmed ownership never authorizes deletion,
regardless of upload success or conflict status.

For PowerShell, after securely providing the account environment variables:

```powershell
$env:ARCHIVIST_RUN_LIVE = "1"
$env:ARCHIVIST_RUN_LIVE_MUTATIONS = "1"
uv run pytest tests/live/test_items.py tests/live/test_multipart.py -m live --no-cov
```

Do not enable these gates in ordinary CI or enable transport debug logs. These
tests mutate real `test_collection` items, even though their payloads are tiny.

## API reference

::: archivist.services.internet_archive.client

::: archivist.services.internet_archive.async_client

::: archivist.services.internet_archive.models

::: archivist.services.internet_archive.item_models
