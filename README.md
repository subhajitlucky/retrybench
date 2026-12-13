# RetryBench

A local Node.js job queue with durable retries, worker leases, and a receipt
that gets written once even when a worker crashes. SQLite is the only storage;
there are no npm dependencies, credentials, Docker containers, or external APIs.

## Run the failure demo

Requires Node.js 22.13+ (tested on Node 24). No install step.

```sh
npm run demo
```

The demo submits the same HTTP request twice, makes attempt 1 fail, and
restarts a worker after killing it between the receipt commit and job
acknowledgement on attempt 2. The last line is the event history read from
SQLite. The script asserts that both submissions returned the same job ID,
the job finished, and exactly one receipt exists. The demo database is
temporary; it isn't your API database.

```text
enqueued → claimed → retry_scheduled → claimed → receipt_written → recovered_after_effect
```

## Try the API

```sh
npm start
```

The server listens on localhost:3000 and starts a worker. It persists to
`retrybench.db`. Delete the database only if you want to discard local history.
Set `RETRYBENCH_DB` to use a different file.

```sh
curl -i http://127.0.0.1:3000/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-1' \
  -d '{"label":"monthly report","failAttempts":1,"maxAttempts":3}'
curl http://127.0.0.1:3000/jobs/YOUR_JOB_ID
```

- **POST /jobs:** New key → 201. Same key and normalized payload → 200 with
  the same job ID. Same key and different parameters → 409.
- **GET /jobs/:id:** Current state, attempts, local receipt, and ordered history.
- **GET /health:** Confirms the HTTP process is answering.

For separate processes, run `npm start -- --no-worker` in one terminal and
`npm run worker` in another. Both must point at the same local SQLite file.
The worker's `--once` runs just one poll, useful for inspecting the demo.

## Why it works

1. **Submission retries are not work retries.** A unique idempotency key
   deduplicates client submissions. Worker attempts are counted separately.
2. **One live owner.** A short SQLite write transaction claims work and
   issues a lease token. A worker whose lease expires cannot write a receipt,
   acknowledge success, or fail the job using its old token.
3. **Recover after uncertain completion.** The receipt and its audit event are
   committed together. Recording success is separate. On lease expiry, another
   worker checks for the durable receipt before deciding whether to retry.
4. **Failures stop.** Explicit failures back off exponentially. Expired
   leases without a receipt can be reclaimed. Work goes to `dead` when the
   attempt limit is exhausted and no receipt exists.

This is **not exactly-once execution**, and it does not promise exactly-once
emails, payments, or other external calls. The guarantee applies only to the
local receipt in SQLite. A production integration would need a provider
idempotency key or an outbox with downstream deduplication. This demo is
intentionally localhost-only and doesn't include authorization, long-running
lease renewal, migration tooling, or distributed storage. Use a local
filesystem, not a network share.

```sh
npm test
```

Tests cover duplicate requests, changed-payload conflicts, retry timing,
attempt exhaustion, stale workers, and the live HTTP routes. The demo
separately exercises a real subprocess exit against a persisted database.
