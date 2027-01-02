# email-validation.org Python SDK

Official Python client for the [email-validation.org](https://email-validation.org) API: validate single addresses,
read credits and usage, run bulk jobs (upload, wait, stream or download the results) and verify webhook signatures.
Synchronous and asynchronous clients, typed results (`TypedDict`) and typed errors. Python 3.11 or later; one
dependency, [httpx](https://www.python-httpx.org/).

Documentation: https://email-validation.org/docs/sdks/python/

## Install

`python3 --version` (on Windows: `py --version`) must show 3.11 or later. In a terminal, make a project folder with
its own virtual environment and add the SDK to it (the steps call the environment's own Python, so no activation
script is needed):

```bash
# macOS and Linux
mkdir ev-quickstart
cd ev-quickstart
python3 -m venv .venv
.venv/bin/python -m pip install email-validation-sdk
```

```powershell
# Windows PowerShell (py is the launcher the python.org installer adds)
mkdir ev-quickstart
cd ev-quickstart
py -m venv .venv
.venv\Scripts\python -m pip install email-validation-sdk
```

In a virtual environment you have activated already, `pip install email-validation-sdk` does the same.

The package is imported as `email_validation`.

## Quick start

Save this as `main.py` in the folder:

```python
import os

from email_validation import EmailValidation

with EmailValidation(os.environ["EV_API_KEY"]) as ev:
    result = ev.validate("accepted@sandbox.email-validation.org")  # a free test address
    print(result["status"], result["reason"], result["action"])  # valid accepted send
```

Create a key under [API keys](https://email-validation.org/app/api-keys/)
([quickstart step 1](https://email-validation.org/docs/quickstart/#key)). The code reads it from the `EV_API_KEY`
environment variable. In the same terminal, run the line for your system, paste the key and press Enter (the key does
not show). In Command Prompt (cmd.exe), run `set /p EV_API_KEY=` instead and paste the key: Command Prompt shows it as
you paste, so run `cls` afterwards to clear the screen.

```bash
# bash or zsh
read -rs EV_API_KEY && export EV_API_KEY
```

```powershell
# Windows PowerShell 5.1 and PowerShell 7 (this window only)
$env:EV_API_KEY = [Net.NetworkCredential]::new('', (Read-Host -AsSecureString)).Password
```

Then run it in the same terminal:
```bash
.venv/bin/python main.py
```

On Windows: `.venv\Scripts\python main.py`.

`status` is one of five: `valid`, `invalid`, `catch_all`, `unknown` or `disposable` (spam traps and frequent
complainers are `valid` with the action `remove`); `unknown` results never cost a credit.

## Client options

```python
import os

from email_validation import EU_BASE_URL, EmailValidation

ev = EmailValidation(
    os.environ["EV_API_KEY"],  # required, no spaces
    base_url=EU_BASE_URL,  # default https://api.email-validation.org; EU_BASE_URL validates and stores in the EU
    timeout=30.0,  # seconds per attempt (see below)
    max_retries=2,  # retries after 429 / 503 answers (and, for reads only, after no answer)
    max_retry_wait=10.0,  # a longer Retry-After is raised to you instead of waited out
)
```

- `timeout` bounds each attempt of a JSON call as a whole (connect, send, the full answer; an answer that has fully
  arrived is never thrown away). For transfers (a file upload, `bulk.results`, `bulk.results_stream`,
  `bulk.download`, `validate_batch`) it is an idle timeout: the attempt fails only when no byte was sent or received
  for that long, so a large but progressing transfer is never cut.
- Bytes still in the send buffers do not count as progress, so a request body adds its drain time,
  `min(size, 4 MiB) / 128 KiB/s` (at most 32 s): an upload's writes and its wait for the answer may take `timeout`
  plus that, and so may the whole attempt of a JSON call with a large body (`bulk.create(emails=…)`).
- Every method takes `request_timeout=` (seconds) to replace `timeout` for that one call, e.g.
  `ev.credits(request_timeout=5)`.
- `base_url` left out or `None` is the default; an empty string raises `ValueError` (from 1.2.0).
- `transport=` replaces the HTTP stack (see "Bring your own HTTP client"); `sleep=` and `clock=` are for tests.

## Validate an address

```python
result = ev.validate(
    "accepted@sandbox.email-validation.org",
    ip_address="203.0.113.7",  # the signer's IP, optional
    timeout=10,  # seconds the service may spend on the check, 5-15 (keep the client timeout a few seconds above)
    fresh=True,  # check again even when the address was checked in the last 12 months
)
```

Results are plain dictionaries described by `TypedDict` types. If a newer API sends a reason or provider this
version does not know, the SDK keeps the raw string. `is_reason()` tells you whether a reason is a known one.

### Up to 25 addresses in one call

```python
items = ev.validate_batch(["accepted@sandbox.email-validation.org", "no_mailbox@sandbox.email-validation.org"])
for item in items:
    if item["result"]:
        print(item["index"], item["result"]["status"], item["result"]["reason"])
    else:
        print(item["index"], "not checked:", item["error"]["code"])
```

You get one item per address, in the order you sent them. Each address costs what `validate` costs, and one given twice
is checked and charged twice. For longer lists, create a bulk job. With `EU_BASE_URL` this call answers `404` until the
EU server has it: use `validate` there.

If the answer breaks off, the results that arrived are kept and the other addresses get a `connection_error` or `timeout`
item: their check may have been charged, as with `internal_error` and `unexpected_response`. An address with any other
`error` cost nothing. Send it again yourself, after the longest `retry_after_s` (seconds) in the answer: the SDK does
not. An error about your key or account, such as `rate_limited`, stops the call, so all the addresses after it can have
that same error.

## Async

```python
import asyncio
import os

from email_validation import AsyncEmailValidation


async def main() -> None:
    async with AsyncEmailValidation(os.environ["EV_API_KEY"]) as ev:
        results = await asyncio.gather(
            ev.validate("accepted@sandbox.email-validation.org"),
            ev.validate("catch_all@sandbox.email-validation.org"),
        )
        for r in results:
            print(r["email"], r["status"])


asyncio.run(main())
```

`AsyncEmailValidation` has the same methods and options. Cancelling the task raises `asyncio.CancelledError` at
once, during a request, a retry wait, a `bulk.wait` poll wait or a stream read; nothing is retried after it.

## Credits, usage and status

```python
from datetime import UTC, datetime, timedelta

credits = ev.credits()  # {"balance": ..., "debt": ..., "pending": ..., "lots": [...]}
# days in the last 90 days (UTC); or group_by="key"
month_ago = (datetime.now(UTC) - timedelta(days=29)).date().isoformat()
usage = ev.usage(from_date=month_ago, group_by="day")
status = ev.status()  # {"status": "operational", ...}
```

## Bulk jobs

Each example below creates exactly one job and follows that job's id: copy one of them, not several (every `create`
is a new job, and a job that starts uses credits).

```python
job = ev.bulk.create(emails=["accepted@sandbox.email-validation.org", "catch_all@sandbox.email-validation.org"])
job = ev.bulk.wait(job["id"], on_progress=lambda j: print(j["status"], j["processed"]))

if job["status"] == "completed":
    csv_bytes = ev.bulk.results(job["id"], filter=["valid", "catch_all"])  # the whole file in memory
    with ev.bulk.results_stream(job["id"]) as chunks:  # chunk by chunk
        for chunk in chunks:
            print(len(chunk))
    size = ev.bulk.download(job["id"], f"results-{job['id']}.csv")  # into a file; the next call resumes a failed one
else:
    # failed, cancelled or expired; or still ready: it could not start, e.g. insufficient_credits (buy credits, then
    # ev.bulk.start(job["id"]))
    raise SystemExit(f"job {job['id']}: {job['status']} ({job['error_code'] or '-'})")
```

Lost a job's id? `list()` returns the jobs this API key created on this server, newest first:

```python
from datetime import UTC, datetime, timedelta

week_ago = (datetime.now(UTC) - timedelta(days=7)).date().isoformat()
page = ev.bulk.list(from_date=week_ago, limit=20)
for job in page["items"]:
    print(job["id"], job["filename"], job["status"])
if page["next_cursor"]:
    page = ev.bulk.list(from_date=week_ago, limit=20, cursor=page["next_cursor"])
```

From a file instead of a list: a path, a binary stream or a `str`, which is the content, never a path (one create
per copy; then fetch the results as above):

```python
import pathlib

job = ev.bulk.create(file=pathlib.Path("customers.csv"), column="email", has_header=True)  # a path
# or: file=io.BytesIO(b"accepted@sandbox.email-validation.org\n"), content_type="text/plain"  (a stream)
# or: file="email\naccepted@sandbox.email-validation.org\n"  (a str is the content)
print("job", job["id"])  # keep the id to follow or download this job later, also if wait() raises
job = ev.bulk.wait(job["id"])
print(job["status"])
```

This is your own list: the job starts by itself and spends credits, at most one for each address.

A job created with `start=False` is analyzed first and then waits in `ready` until you start it: call `start` once
it is `ready` (a start while it is still `analyzing` answers `409`), then `wait()`. First see how many addresses it has:

```python
import time

job = ev.bulk.create(emails=["accepted@sandbox.email-validation.org"], start=False)

# start=False: the job is analyzed first, and a start before it is ready answers 409. Poll until it is ready.
deadline = time.monotonic() + 600
while job["status"] == "analyzing" and time.monotonic() < deadline:
    time.sleep(5)
    job = ev.bulk.get(job["id"])
if job["status"] != "ready":
    raise SystemExit(f"not ready: {job['status']}")  # still analyzing at the deadline, or failed

print(f"{job['id']}: {job['unique_emails']} addresses to check")
```

Stop here and look at the number: nothing has started, and nothing is charged yet. Starting a list of your own spends
credits, at most one for each address counted. To start it, use the id printed above:

```python
job_id = "job_3Fv8QpL2xM7nC1rT9kW4yB"  # the id printed above
ev.bulk.start(job_id)
job = ev.bulk.wait(job_id)
print(job["status"])
```

- `file=` takes bytes, text, a path (`os.PathLike`) or a binary file object; it is read once and sent with a
  `Content-Length`. Pass exactly one of `emails=` and `file=`.
- `wait()` polls every `interval` seconds (default 5, at least 1) until the job is `completed`, `failed`,
  `cancelled` or `expired`, or is still `ready` with an `error_code` (it could not start and will not move on by
  itself). `timeout=` gives up earlier with `APIConnectionError` (`code` `timeout`).
- `filter` is `"all"`, one status or a non-empty list (tuple, set or other iterable) of statuses; anything else
  (`[]`, `"all"` in a list, a retired name such as `risky`) raises `ValueError` before any request.
- `range="bytes=…"` (on `results` and `results_stream`) fetches a part of the file: only `filter="all"` (or a single
  status of `valid`, `invalid` or `unknown` with `escape_formulas=False`) with the original columns can be fetched in
  parts; another shape answered whole raises `InvalidRequestError` and the body is not read.
- `download(job_id, path, resume=True)` streams into `<path>.<job id>.<shape>.part` beside `path` (e.g.
  `results.csv.job_….all-original-escaped.part`) and moves it onto `path` once it is complete, then returns the file
  size. A file already at `path` is replaced only then, and left as it was if the call fails. A failure keeps the
  partial file: with `resume` the next call fetches only its missing end (`Range: bytes=<size>-`). It continues that
  job's own partial file for the same `filter`, `columns` and `escape_formulas`, never the file at `path`, so the same
  path can be reused across jobs, and a second call after success downloads the file again. Shapes the API cannot
  serve in parts (several statuses, `catch_all` or `disposable` alone, `columns="email_only"`, one status with formula
  escaping) always start from byte 0. Run one download per path at a time. A symbolic link at `path` is followed (its target is replaced) and
  the file keeps its permissions; a directory or other non-file at `path` raises `OSError` before any request. On
  macOS and Linux the partial file is readable only by its owner (so is a new file at `path`; on Windows they get the
  permissions of the folder), and a symbolic link or other non-file at its
  name raises `OSError` before any request. If a resume raises `EmailValidationError` (`unexpected_response`), call
  again with `resume=False` to start over.
  Where the partial file's name would be longer than 255 bytes, a hash stands in place of the result's file name.
  Leftover `*.part` files of other jobs or options beside `path` can be deleted.

## Handle errors

```python
from email_validation import EmailValidationError, InsufficientCreditsError, RateLimitError

try:
    ev.validate("accepted@sandbox.email-validation.org")
except InsufficientCreditsError:
    ...  # buy credits; nothing was charged
except RateLimitError as err:
    if err.code == "key_daily_cap":
        print("the key's daily cap is used: wait until 00:00 UTC or raise it")
    elif err.retry_after is None:
        print("no Retry-After: wait a few seconds, then retry")
    else:
        print("retry in", err.retry_after, "seconds")
except EmailValidationError as err:
    print(err.code, err.status, err.request_id)
    print(err)  # message (Kind, status …, code …, request id …)
```

Every error has `status` (0 when no answer arrived), `code`, `message`, `request_id`, `retry_after` and `headers`.
Branch on the class or on `code`, never on the message. Classes: `InvalidRequestError` (400, 411, 413, other 4xx, a
malformed job id, a refused range), `AuthenticationError` (401), `InsufficientCreditsError` (402),
`PermissionDeniedError` (403), `NotFoundError` (404), `ConflictError` (409), `RateLimitError` (429),
`ServiceUnavailableError` (503), `ServerError` (500 and other statuses, a redirect included) and
`APIConnectionError` (no answer: `connection_error` or `timeout`). An answer that is not JSON is an
`EmailValidationError` with `code` `unexpected_response`. Bad arguments raise `ValueError` or `TypeError`.

## Retries, timeouts and cancellation

- The API's `429` and `503` answers are never charged, so they are retried for every call (up to `max_retries`), waiting
  the `Retry-After` seconds or, without one, a short backoff with jitter (0.25-0.5 s, then 0.5-1 s, …). A
  `key_daily_cap` error, or a wait longer than `max_retry_wait`, is raised at once. The daily key cap resets the next
  day.
- A `429` or `503` of something in between (a proxy, a gateway) does not say whether the API got the request: after it
  only a read, and a list with its `Idempotency-Key`, are sent again. A check sent twice could be charged twice.
  Starting a list again yourself is safe: a list that has begun is returned as it is and charged once, so do not cancel
  it because of such an answer.
- Results are taken only from an answer that says `text/csv`. A web page in its place (a company proxy, the sign-in page
  of a hotel network) is an error that names the status and the type, and an older results file stays as it was. If you
  put an HTTP client of your own into the SDK, it has to pass the answer's `Content-Type` on: without it, results are
  refused.
- No answer (a network failure or a timeout) is retried for reads (GET) and `bulk.create` only: a check, a start or a
  cancel that reached the service may already have been applied or charged, so it is never sent twice. A results
  stream or download is never retried once a byte reached you. Nothing else is retried (400-428, 500, 502, 504).
- `bulk.create` sends an `Idempotency-Key`, the same on every attempt of one call, so a list whose answer was lost is
  sent again and still makes one job, charged once. That key is random and ends with the call. **If your program may
  run twice** (a cron job, a queue, a restart), pass your own `idempotency_key`, the same for the same list, such as
  the SHA-256 of the file: within 24 hours the API answers with the first job, also when that one failed or was
  canceled. The API does not compare the content: another list of the same size under the same key gets the first job.
  The same key with another size, type or option is a `ConflictError`. A conflict with a `Retry-After` means the first
  upload is still being stored: look for its job before you send the list without that key.
- A `bulk.create` that still ends in a `timeout` or `connection_error`, or is cancelled (`asyncio.CancelledError`, async
  client), may still have created the job: the service can receive the whole list after the SDK stopped waiting, and
  unless you passed `start=False` that job runs and is charged. Call it again with the same key of your own. Without one,
  before you upload the list again, look for the job under **Bulk lists** in the dashboard (jobs created through the
  API are listed there too, as "Untitled list" with their upload time). A webhook cannot tell you: a job created
  through the API sends `bulk.completed` / `bulk.failed` only to the endpoint you passed as `webhook_endpoint_id`, and
  only when the job ends.
- Timeouts: see "Client options" (`timeout` per attempt, idle for transfers, `request_timeout` per call).
- Cancellation: the async client stops at once on task cancellation (`asyncio.CancelledError`); the sync client does
  not support cancellation, so use `request_timeout` to limit a call.

## Verify webhooks

This example uses [Flask](https://flask.palletsprojects.com/): add it to the project with
`.venv/bin/python -m pip install flask` (on Windows: `.venv\Scripts\python -m pip install flask`).

```python
import os

from email_validation import WebhookVerificationError, verify_webhook
from flask import Flask, request

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 1024 * 1024  # at most 1 MB, else a 413


@app.post("/webhooks/email-validation")
def webhook():
    try:
        event = verify_webhook(request.get_data(), request.headers, os.environ["EV_WEBHOOK_SECRET"])
    except WebhookVerificationError:
        return "invalid signature", 400
    if event["type"] == "bulk.completed":
        print("job done", event["data"]["job_id"])
    return "", 204
```

Pass the raw body (bytes or str, before any JSON parsing) and the headers: a `dict` (string or list values) or any
object with `items()`, such as Flask's, Django's or Starlette's headers; names match in any case and repeated values
are joined. `tolerance=` (default `DEFAULT_WEBHOOK_TOLERANCE`, 300 s) bounds the timestamp's age. Deduplicate on the
`webhook-id` header (retries reuse it), answer `2xx` quickly, and expect `webhook.test` events from **Send test** in
the dashboard. `sign_webhook()` makes a valid signature for local tests.

## Constants

```python
from email_validation import (
    DEFAULT_BASE_URL,
    DEFAULT_WEBHOOK_TOLERANCE,
    ERROR_CODES,
    EU_BASE_URL,
    REASONS,
    REASONS_BY_STATUS,
    STATUSES,
    TERMINAL_BULK_JOB_STATUSES,
    is_reason,
    is_status,
    sandbox_address,
)

print(STATUSES)  # ('valid', 'invalid', 'catch_all', 'unknown', 'disposable')
print(sandbox_address("no_mailbox"))  # no_mailbox@sandbox.email-validation.org, free to check
print(is_status("risky"), is_reason("accepted"))  # False True
```

Also `ACTIONS`, `SMTP_PROVIDERS`, `BULK_JOB_STATUSES`, `WEBHOOK_EVENTS`, `SANDBOX_DOMAIN` and the types `Status`,
`Reason`, `Action`, `BulkJobStatus`.

## Bring your own HTTP client

```python
import os

import httpx

from email_validation import EmailValidation, HttpxTransport

client = httpx.Client(proxy="http://proxy.internal:3128")
ev = EmailValidation(os.environ["EV_API_KEY"], transport=HttpxTransport(client))  # you close your client
```

`HttpxTransport(client)` / `AsyncHttpxTransport(client)` wrap your configured `httpx.Client` / `httpx.AsyncClient`
(proxies, TLS); redirects are never followed, even when your client was created with `follow_redirects=True`. Any
object with `send(request) -> HttpResponse` and `close()` also works (async: `send` and `aclose`), for example in
tests; an optional `stream(request, chunk_size) -> HttpStream` lets `results_stream`, `download` and
`results(range=...)` read in chunks. With `stream()`, the SDK bounds a stream's wait for the answer and for each read
itself, whatever the transport does; the async client also bounds every JSON call. Give your transport timeouts: only
its own timeouts bound a sync transport's `send()` (its JSON calls), and `results_stream` and `download` through a
transport without `stream()`, which then read the whole body in one `send()` call. So does `validate_batch`: without
`stream()`, an answer that breaks off is lost whole, with the results that had arrived and were charged.

A transport of your own gets the API key in `request.headers["authorization"]` (`Bearer <key>`). `HttpxTransport` and
`AsyncHttpxTransport` (exactly those classes) get the request without that header: httpx adds it when it sends and takes
it off again once the answer arrived or the send failed, so no frame of the SDK holds the key in plain text. A subclass
of them counts as a transport of your own unless it declares `keyed_requests = True` in its class body (`keyed_requests`
is a read-only property there, so setting it on an instance fails).

A transport that only wraps one of them (to add a header, say) can keep that protection by declaring
`keyed_requests`: it then gets the request without the header and with the key hidden in its `key` field, and must
hand every request on to the transport it wraps, unchanged or through `dataclasses.replace` (which keeps `key`):

```python
import dataclasses

class Tagged:
    def __init__(self, inner):
        self._inner = inner

    @property
    def keyed_requests(self):  # read once, when the client is created
        return getattr(self._inner, "keyed_requests", False) is True

    def send(self, request):
        return self._inner.send(dataclasses.replace(request, headers={**request.headers, "x-tag": "1"}))

    def close(self):
        self._inner.close()
```

A proxy that forwards attributes to an `HttpxTransport` through `__getattr__` gets `keyed_requests` from it too: if
it rebuilds each request from its fields instead of handing it on, the key is dropped and calls fail with an
`AuthenticationError` (nothing is sent with a key, nothing is charged). Hand the request on, or answer
`keyed_requests` with `False` to get the plain header as before.

A transport of your own must also keep three rules, or a validation or a bulk list can be charged twice, or a call
can get another call's answer:

- Never send a request again by itself: no retrying library, adapter or proxy. The SDK's retry rules decide what may
  be sent again; a validation, bulk upload, start or cancel that reached the service may already have been charged or
  applied.
- Send every non-GET request on a fresh connection that is not reused, so no library resends it when a kept-alive
  connection turns out to be dead.
- Close a connection whose answer it did not read to the end (after an error or an interrupted read), or the next
  call can read that answer: the result of another address.

`HttpxTransport` and `AsyncHttpxTransport` need none of this: httpx never sends a request again by itself, not even
on a kept-alive connection that turns out to be dead, and the SDK closes a connection whose answer it did not read to
the end. That holds for your own `httpx.Client` too, unless you mount a transport or an event hook that retries.

## Privacy

The API key travels only in the `Authorization` header: never in a URL, a log line, an error message or the `repr()` of
the client, its configuration, a request or a response (those also hide the checked address). When the client uses the
httpx transports (the default, passed as `transport=`, or wrapped in a transport that declares `keyed_requests`), no
frame of the SDK holds the key in plain text either, also when a call is interrupted, cancelled or made after `close()`.
The SDK writes nothing to stdout or stderr and sends no telemetry.

## Licence

This package is licensed under MIT. See LICENSE.
