# qlite

[![Build Status](https://github.com/bool64/qlite/workflows/test-unit/badge.svg)](https://github.com/bool64/qlite/actions?query=branch%3Amaster+workflow%3Atest-unit)
[![Coverage Status](https://codecov.io/gh/bool64/qlite/branch/master/graph/badge.svg)](https://codecov.io/gh/bool64/qlite)
[![GoDevDoc](https://img.shields.io/badge/dev-doc-00ADD8?logo=go)](https://pkg.go.dev/github.com/bool64/qlite)
[![Time Tracker](https://wakatime.com/badge/github/bool64/qlite.svg)](https://wakatime.com/badge/github/bool64/qlite)
![Code lines](https://sloc.xyz/github/bool64/qlite/?category=code)
![Comments](https://sloc.xyz/github/bool64/qlite/?category=comments)

A small embedded message queue on top of SQLite, for apps that already have (or can afford) a local SQLite file
and want background jobs without running Redis, RabbitMQ or any other extra service.

The goal is **simple and low-maintenance**, not throughput: the table is the single source of truth, in-process
signalling only wakes the poller up early.

## When to use

Good fit:

* background work inside one process that must survive restarts: image processing, indexing, thumbnails,
  sending emails/webhooks, cache warm-up, imports;
* retry with backoff of flaky calls (`ErrRetryAfter`);
* chaining steps ("when A succeeds, enqueue B") without losing B on a crash;
* tens to a few thousand messages per second at most, low operational budget.

Not a fit:

* multiple processes/hosts consuming one queue (no cross-process wake-ups, SQLite is not a network database);
* exactly-once semantics, strict ordering across concurrent consumers, fan-out/pub-sub to many subscribers;
* high-throughput streaming.

## Semantics

* **At-least-once.** A message that was claimed but never finished (crash, kill) is delivered again after
  `StartExpire` (default 1h). Make handlers idempotent.
* **One consumer per topic**, payload type is enforced on `Publish` (`AddConsumer[V]`).
* **Concurrency is capped per consumer** with `ConsumerOptions.Concurrency` (default 1, so one topic is processed
  strictly in order of id). There is no global cap across topics.
* **Completion is atomic.** Archive + delete + follow-up messages (`PublishOnSuccess`) happen in one transaction.
* **Failures are archived.** A handler error archives the message with `error` set. To retry, return
  `ErrRetryAfter(time)`; the message is picked up again at that time (no external `Poll()` needed).
* Every message that was claimed counts a try, even if the process died, so `tries` shows poison messages.
* Processed messages move to `message_archive`, which keeps the **newest 10000** rows: cleanup runs at start and then at
  most once an hour. Count-based, so a quiet app never loses its recent history. Tune or disable with
  `qlite.WithArchiveCleanup(limit, every)`; `limit = 0` keeps everything forever and also turns off the automatic
  vacuum described below, so run `VACUUM` yourself from time to time.
* **File size:** `DELETE` in SQLite does not shrink the file, it only frees pages for reuse. After each cleanup qlite
  checks `PRAGMA freelist_count / page_count` and runs `VACUUM` when at least half of a file bigger than 1 MiB is free,
  so the file shrinks by half or more. `VACUUM` blocks other statements while it runs (single connection) and needs
  temporary disk space of about the database size; both are small for a queue.
* **Wake-ups:** `Publish` and finished consumers wake the poller immediately; scheduled retries wake it at their
  time; `PollInterval` (default 1m) is a fallback that also recovers expired claims.

## Setup

`qlite.Open` opens a **dedicated SQLite file** with a single connection (see "SQLite notes") and applies the
bundled migrations. Pure-Go driver (`modernc.org/sqlite`), no cgo.

```go
st, err := qlite.Open("queue.sqlite") // ":memory:" works for tests
if err != nil {
    return err
}

b := qlite.NewBroker(st, qlite.WithLogger(logger)) // logger is a ctxd.Logger, optional
defer b.Close(ctx)
```

Already have a `*sqluct.Storage` (e.g. with tracing, own pool settings)? Apply `qlite.Migrations` (goose-style SQL in
an `embed.FS`) yourself and pass it to `NewBroker`; it must use SQLite dialect and `?` placeholders.

Dependencies: `sqluct`, `ctxd`, `gooselite`, `modernc.org/sqlite`. Migrations are applied with `gooselite`, which keeps
process-wide dialect and logger settings (it logs applied migrations to stderr by default).

## Usage

```go
// Register consumers at startup. Messages persisted before a restart are picked up automatically.
err := qlite.AddConsumer(b, "resize", func(ctx context.Context, job ResizeJob) error {
    return resize(ctx, job)
}, func(o *qlite.ConsumerOptions) {
    o.Concurrency = 4
    o.StartExpire = 10 * time.Minute // redeliver if not finished in 10 minutes
})

// Publish from anywhere.
err = b.Publish(ctx, "resize", ResizeJob{Path: "a.jpg"})
```

Retry later:

```go
func(ctx context.Context, u string) error {
    if err := call(ctx, u); errors.Is(err, errRateLimited) {
        return qlite.ErrRetryAfter(time.Now().Add(time.Minute))
    } else {
        return err // archived with the error
    }
}
```

Chain steps (the follow-up is enqueued atomically with the parent being archived, and only if it succeeded):

```go
err = b.Publish(ctx, "download", url, func(m *qlite.Message) {
    m.PublishOnSuccess("index", url)
})
```

Shutdown:

```go
// Stops polling, waits for running handlers (they are not cancelled), later Publish returns ErrClosed.
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
_ = b.Close(ctx)
```

## Listing messages

`b.List(ctx, opts)` is a read-only, paginated view for admin pages and reports. Pages are newest first and use a
cursor (`Before`) instead of offsets, so they do not shift while new messages arrive.

```go
// Failed messages of one topic, 20 per page.
page, err := b.List(ctx, qlite.ListOptions{Topic: "resize", Archived: true, FailedOnly: true, Limit: 20})
for _, m := range page.Messages {
    fmt.Println(m.ID, m.Topic, m.Error, m.Tries, m.Payload.Val) // Payload is decoded JSON (map, slice, ...).
}

// Next page, until page.Next == 0.
page, err = b.List(ctx, qlite.ListOptions{Topic: "resize", Archived: true, FailedOnly: true, Limit: 20, Before: page.Next})
```

* `Archived: false` lists pending and running messages, `Archived: true` lists processed ones (`FailedOnly` keeps
  those with an error). They have independent ids, so they are separate lists.
* History is only as long as the archive: with the default cleanup only the newest 10000 messages are there.

## Monitoring

`b.Stats(ctx)` returns a cheap snapshot for a metrics endpoint or a health page: `Pending` (including scheduled
retries), `Running`, `Archived` counts, and database `FileBytes` / `FreeBytes`.

```go
s, _ := b.Stats(ctx)
log.Printf("queue: %d pending, %d running, %d archived, file %d bytes (%d free)",
    s.Pending, s.Running, s.Archived, s.FileBytes, s.FreeBytes)
```

## SQLite notes

* SQLite allows one writer at a time. With several pooled connections in one process, concurrent writers can fail
  with `database is locked` (`SQLITE_BUSY`) unless a busy timeout is configured. Limiting the pool to **one
  connection** (`MaxOpen=1`) sidesteps this; the cost is that code holding a transaction must not use the plain DB
  handle meanwhile (it would wait for the only connection forever). qlite only uses the tx inside `InTx`.
* Multiple processes can open the same file, but only the publisher's own process is woken immediately; others
  see messages after `PollInterval`. Claims are compare-and-swap, so a message is not claimed twice, but this is
  not a supported topology. WAL does not work on network filesystems.
* Keep the queue in its own file so queue writes do not contend with application data.

## Schema

`message` holds pending messages, `message_archive` holds finished ones (same columns): `topic`, `payload` (JSON),
`header` (JSON), `created_at`, `try_after`, `started_at`, `processed_at`, `tries`, `elapsed`, `error`,
`on_success` (JSON follow-ups). Times are unix seconds. Both are plain tables, so inspecting or fixing the queue
is a `sqlite3` away.

