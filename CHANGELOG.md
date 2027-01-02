# Changelog

All notable changes to the Python SDK. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and the SDK uses [Semantic Versioning](https://semver.org/): a new vocabulary value, option or operation is a minor
release; a removed or renamed public symbol is a major one. The SDK targets API v1 (`/v1/…`).

## [1.4.6] - 2027-01-02

### Fixed

- `AsyncEmailValidation` raises at once, when you make it, if `httpx` refuses your server's proxy or certificate
  settings, as `EmailValidation` does and as versions before 1.4.5 did. In 1.4.5 that error came from the first check.

Please update to 1.4.6.

## [1.4.5] - 2027-01-01

### Changed

- A client keeps its connection open for 60 seconds between calls, where it was 5 (on macOS it stays 5). Calls a few
  seconds apart no longer open a new connection each, so they answer sooner. An `httpx` client you pass in yourself
  keeps its own settings.

### Fixed

- One `AsyncEmailValidation` can be used in several event loops, for example one `asyncio.run` for each job. A call in
  a second loop could fail with `RuntimeError: Event loop is closed`, and a check that failed so may have been charged.

Please update to 1.4.5.

## [1.4.4] - 2027-01-01

### Fixed

- `bulk.download` takes a result path over 259 characters on Windows. In 1.4.3 such a download could still fail at its
  end, when the finished file was moved to its place.

Please update to 1.4.4.

## [1.4.3] - 2026-12-31

### Fixed

- `bulk.download` takes long result paths. A long path could fail on Windows, and a file name of about 200 characters
  or more could fail on every system, because the partial file's name is longer than the result's.

Please update to 1.4.3.

## [1.4.2] - 2026-12-31

### Fixed

- An unusual answer in place of a result now ends in the error for unexpected answers.

## [1.4.1] - 2026-12-31

### Security

- Security fixes. Please update to 1.4.1.

## [1.4.0] - 2026-12-28

Two new calls.

### Added

- `validate_batch`: up to 25 addresses in one call (`POST /v1/validate/batch`), one item per address in the order sent. The EU
  server answers `404` until it has this request.
- `bulk.list`: the jobs the API key created, newest first, by day and page by page (`GET /v1/bulk`), to find a job whose id
  was lost.

## [1.3.0] - 2026-12-28

### Added

- The reason `unspecified` (in `REASONS`): an `invalid` address whose exact cause is not known. Its action is
  `remove`, as for every other `invalid`.
- `bulk.create` (both clients) sends an `Idempotency-Key`, the same on every attempt of one call, so a list sent again
  after a lost answer makes one job and is charged once. It is now retried after a network failure or a timeout, and
  after a `409` with `Retry-After` (the first upload is still being stored). `idempotency_key` sets your own key, for a
  program that may run twice.

### Fixed

- `validate`, `bulk.start` and `bulk.cancel` are sent again after a `429` or `503` only when the answer is the API's
  own. The error page of a proxy or gateway in between does not say whether the API got the request, and a check sent
  twice is charged twice: the call now ends with the error. Reads, and `bulk.create` with its key, are sent again as
  before.
- Results are taken only from an answer that says `text/csv`. When something in between answers with a web page (a
  company proxy, the sign-in page of a hotel network), the call ends with an error that names the status and the type.
  Before, that page was handed over as the results, and a download replaced an older file with it. If you put an HTTP
  client of your own into the SDK, it has to pass the answer's `Content-Type` on: without it, results are refused. Its
  header names may be in any case.

## [1.2.0] - not released separately (included in 1.3.0)

Bug fixes, one behaviour change and one stricter check. An empty `base_url` is refused. The base URL must be `https://`
(plain `http://` only to `localhost`, `127.0.0.1` or `[::1]`) and must name a host, so a mistyped one fails when the
client is created. There is no 1.1.1 of the Python SDK.

### Changed

- `base_url=""` raises `ValueError` when the client is created (both clients), as the JavaScript SDK does. Leave
  `base_url` out, or pass `None`, for the default.
- Python 3.11 or later (`requires-python = ">=3.11"`): Python 3.10 reached its end of life on 2026-10-01. pip on 3.10
  keeps installing 1.1.0. CI tests the SDK today on Python 3.14 and 3.15, each where a CI runner has it; it tests 3.11,
  3.12 and 3.13 too where CI has them installed, which no CI runner has yet.
- `base_url` must be an `https://` URL; plain `http://` is accepted only for `localhost`, `127.0.0.1` and `[::1]` (local
  testing). Any other `http://` base URL is now refused when the client is created.
- `bulk.results(range=…)` (both clients) decides at the status, as `results_stream` does. A range that the API answered
  with the whole file (`200`) raises `InvalidRequestError` and the body is closed unread. It used to be downloaded first
  (up to 100 MB, and a stall there was a retried `timeout`).
- Docs: a `bulk.create` that ends in a `timeout` or `connection_error`, or is cancelled (`asyncio.CancelledError`, async
  client), may still have created the job (and, unless `start` was off, charged it). The README says to look for it
  under **Bulk lists** in the dashboard before uploading the list again. A webhook reaches only the job's own
  `webhook_endpoint_id` endpoint, and only when the job ends.
- Docs: "Bring your own HTTP client" says what a transport of your own must do: never resend a request by itself, send
  every non-GET request on a fresh connection, and close a connection whose answer it did not read to the end.
- Docs: the README's file example prints the job's id right after `bulk.create`, so the id is still shown when `wait()`
  raises.
- The `__cause__` of a `connection_error` or `timeout` now describes the network error in words. Code that read httpx's
  own error through it no longer finds it: use the error's `code`.
- An API key is one word of printable ASCII; any other text raises `ValueError` when the client is created.
- `bulk.download` writes a `.part` file beside the path and moves it onto the path when complete. A second call
  downloads again.

### Fixed

- Reliability fixes for list runs. Please update.
- Fixes for list downloads. Please update to 1.3.0.
- A `base_url` that names no host is now refused with `ValueError` (both clients) when the client is created, instead of
  creating a client whose every call fails. That covers `https:///v1` (`v1` is a path, not a host; `https://` and
  `https:///` were already refused). It also covers an authority with only a user info, a port or empty brackets
  (`https://user@/v1`, `https://:8443`, `https://[]`), `https://[::]`, a host of only dots, a bad percent escape, and a
  percent-encoded dot or space. A host with an ASCII space or control character is refused the same way, so a base URL
  read from an env file with a trailing newline now fails at construction.
- A `Retry-After` date in the old RFC 850 form (two-digit year) is now read by the rule of RFC 9110: a year more than 50
  years ahead of the clock is in the past century. It used a fixed pivot (70 and later meant 19xx). Only absurd
  `Retry-After` values were affected.
- Fixes for interrupted checks. Please update to 1.3.0.

### Security

- Security fixes. Please update to 1.3.0.

## [1.1.0] - 2026-11-06

Hardening: one behaviour for retries, timeouts, errors, bulk transfers and webhooks across the official SDKs. The 1.0
API is unchanged.

### Added

- `bulk.results_stream(job_id, …)`: the result CSV as byte chunks (a context manager; async: `async with` /
  `async for`). Error answers are retried before the first chunk; a range answered whole is refused unread.
- `bulk.download(job_id, path, resume=True, …)`: streams the results into a file and resumes a partial file
  (`Range: bytes=<size>-`; a `416` with `Content-Range: bytes */<size>` means already complete).
- `request_timeout=` on every method (each poll of `bulk.wait` included).
- `bulk.create(file=…)` also takes a path (`os.PathLike`), a binary file object, `bytearray` and `memoryview`.
- `clock=` on both clients (the "now" for `Retry-After` dates); `is_status()`, `is_reason()`, the `Reason` type,
  `DEFAULT_WEBHOOK_TOLERANCE` (`DEFAULT_TOLERANCE` stays as an alias); `EmailValidationError.headers` and `.kind`.
- `verify_webhook` accepts header values that are lists and repeated `items()` pairs (joined with a space), and
  `tolerance=None` for the default.
- Transports may offer `stream(request, chunk_size)` (`HttpStream`, `AsyncHttpStream`); `HttpRequest.transfer`.
  With `stream()` the SDK bounds the wait for the answer and for each read itself; through a transport with only
  `send()`, a results download (and a sync JSON call) is bounded only by that transport's own timeouts.

### Changed

- `timeout` must be a positive, finite number (`0`, NaN, `None` raise `ValueError`). For JSON calls it now bounds
  the whole attempt (a server trickling bytes, in the answer's head or its body, can no longer keep a call alive), and
  an answer that has fully arrived is always returned; for uploads and results downloads it is an idle timeout. The
  sync `HttpxTransport` runs each JSON attempt on a pooled worker thread (with the caller's context variables), so
  the bound holds while the answer's head arrives too.
- A request body adds its drain time, `min(size, 4 MiB) / 128 KiB/s`: an upload's writes and its wait
  for the answer may take `timeout` plus that (the answer's body is idle-bounded by `timeout` again), and so may the
  whole attempt of a JSON call with a large body (`bulk.create(emails=…)`). Bytes still in the send buffers do not
  show as progress, so a strict `timeout` cut uploads the server had already received in full.
- `str(error)` shows the kind, status, code and request id after the message; `error.message` is unchanged.
- `bulk.results` refuses `filter=[]` and `"all"` inside a list (`ValueError`, as for unknown names), before sending.
  Any other iterable of statuses (a list, tuple, set or generator) is still accepted, as in 1.0.
- `bulk.wait(interval=None)` means the default 5 s instead of raising `TypeError`.
- `verify_webhook` refuses a signed body that is JSON but not an object (`The webhook body is not JSON.`); a
  `webhook-signature` joined with `, ` verifies every entry.
### Fixed

- `Retry-After`: only ASCII digits are seconds (`"²"` no longer raises, `"٣"` is not 3); only HTTP dates (IMF-fixdate,
  RFC 850, asctime) are dates, with a true ceiling against the injected clock; a huge value no longer overflows.
- `bulk.create(file=5)` raises `TypeError` instead of sending five zero bytes.
- The async client no longer cuts a slow but progressing upload at `timeout`: the body goes to httpx in 64 KiB
  slices (with a `Content-Length`), so each write has its own timeout.
- `results(range=…)` asks for an uncompressed body (`accept-encoding: identity`), as the streams do, so byte offsets
  count in the file itself.
- A `Retry-After` of more than 4300 digits no longer raises `ValueError` (it is a wait too long to take).
- A results stream whose answer arrived just as the wait for it timed out no longer leaves a pooled connection open.
- A failure while reading a header map of the wrong shape is `Missing webhook headers.`, not an `AttributeError`.

### Security

- Security fixes. Please update to 1.1.0 or later.

## [1.0.1] - not released separately (included in 1.1.0)

- `verify_webhook`'s `headers` is typed `WebhookHeaders` (anything with `items()`), so Flask's `request.headers`
  type-checks.

## [1.0.0] - 2026-11-04 (PyPI)

- First release.
