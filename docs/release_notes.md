# 1.6.2 release notes

## Added

- `service_resource` on `ServiceError` and its subclasses: the sanitized
  `Resource` text from an S3 error, bounded to 1,024 characters. Internet
  Archive often puts the specific reason for a refusal there. `service_message`
  and exception text are unchanged.
- `SpamRejectionError`, raised when Internet Archive answers HTTP 503 and its
  message or resource text contains `appears to be spam`. Retrying the same
  request unchanged will not help. It subclasses `RateLimitError`, so existing
  handlers still catch it; check for it first to stop retrying.

## Known limitations

- The spam phrase comes from the official `ia` client. It has not yet been
  confirmed against a spam refusal captured by Archivist.

# 1.6.1 release notes

## Fixed

- Every public model can be pickled again, so results can cross a process
  boundary (for example, as a `multiprocessing` return value) and be copied with
  `copy.deepcopy()`. Models that hold a read-only mapping raised
  `TypeError: cannot pickle 'mappingproxy' object`: `InternetArchiveItem`
  (`metadata`), `InternetArchiveUploadOptions` (`metadata`),
  `InternetArchiveUploadLimit` (`counters`), `InternetArchiveSystemStatus`
  (`queues`), `InternetArchiveCdxRecord` (`fields`, and so any
  `InternetArchiveCdxResult`), and `InternetArchiveSuccessStatus` (mapping
  `outlinks`). Errors that carry these models, such as
  `InternetArchiveUploadError`, pickle as well. Unpickled models are equal to
  the originals and their mappings are still read-only.

## Changed

- `InternetArchiveSuccessStatus` now stores `outlinks` read-only when it is
  built directly: a mapping is copied into a `MappingProxyType` and a sequence
  into a tuple. Parsed responses already used these types.

# 1.6.0 release notes

## Added

- `task_summary()`, `queue_derive()`, and `task_status()` on
  `InternetArchiveClient` and `AsyncInternetArchiveClient`, backed by the
  [Tasks API](https://archive.org/developers/tasks.html), with the models
  `InternetArchiveTaskSummary`, `InternetArchiveTaskSubmission`,
  `InternetArchiveTaskStatus`, `InternetArchiveTaskState`, and
  `InternetArchiveTaskNotFoundError`.
  - `task_summary()` returns the account's queued, running, error, and paused
    catalog tasks. IAS3 `check_limit`, behind `upload_limit()`, does not count
    this backlog.
  - `queue_derive()` submits only `derive.php`. It returns the existing task
    with `already_pending=True` when a derive is already queued, running or
    paused for the item, so a retry after a lost response is safe. Failed
    derives are not counted, and a new derive is submitted.
  - `task_status()` returns an `InternetArchiveTaskStatus`. Unrecognized
    `wait_admin` values map to `UNKNOWN` and keep the raw value. A history row
    means `FINISHED`; `finished_at` is always `None`, and the row's opaque
    integer `finished` value is exposed as `finished_marker`. A missing task
    raises `InternetArchiveTaskNotFoundError`.
  - Task requests report `task-summary`, `task-submit-check`, `task-submit`,
    and `task-status` request phases.
- `transfer_missing_file()` on `InternetArchiveClient` and
  `AsyncInternetArchiveClient`. It PUTs one missing original into an item the
  caller owns after a fresh `whoami` and metadata read, with no hashing,
  polling, checksum verification, or derive gating. The PUT carries
  `If-None-Match: *` and is sent once through the mounted session adapter. It
  returns `InternetArchiveUploadResult`; a failed or unacknowledged PUT raises
  `InternetArchiveUploadError`. Callers that subclassed the client to use its
  private recovery helpers should switch to it.
  - `InternetArchiveRecoveryConflictError`, a subclass of
    `InternetArchiveRecoveryError`, for refusals that need operator action.
  - `InternetArchiveRecoveryReason`, a stable enum of why a transfer was
    deferred or refused: `metadata_unresolved`, `slot_occupied`,
    `listing_not_authoritative`, `ownership_mismatch`, `item_restricted`,
    `size_changed`, and `provenance_missing`.
- `parse_retry_after` is exported from `archivist` (and `archivist.core`).

## Changed

- `InternetArchiveRecoveryError` and `InternetArchiveRecoveryDeferredError`
  gain a `reason` attribute, which is `None` outside `transfer_missing_file()`.

## Breaking changes

- 503 SlowDown and 429 responses now raise `RateLimitError` on every Internet
  Archive path. Before, only the task methods did, and every other path raised
  `InvalidServiceResponseError`. A 503 with only a `Retry-After` header is also
  a `RateLimitError`; a 503 with neither stays `InvalidServiceResponseError`.
  The error keeps `status_code`, `service_code`, `service_message`,
  `request_id`, `request_phase`, and `retry_after`.

## Known limitations

- The `already_pending` check in `queue_derive()` only sees derives submitted
  by the caller's own account.
- `queue_derive()` has not yet submitted a task against the live API. Its
  read-only checks and every other task method were verified live.
