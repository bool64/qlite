package qlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bool64/qlite"
	"github.com/bool64/sqluct"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errBoom = errors.New("boom")

func newStorage(t *testing.T) *sqluct.Storage {
	t.Helper()

	st, err := qlite.Open(filepath.Join(t.TempDir(), "queue.sqlite"))
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, st.DB().Close()) })

	return st
}

func count(t *testing.T, st *sqluct.Storage, table string) (n int) {
	t.Helper()
	require.NoError(t, st.DB().QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))

	return n
}

// Backlog bigger than concurrency must drain without any external Poll():
// finishing a consumer has to wake the poller.
func TestBroker_backlogDrainsWithoutExternalPoll(t *testing.T) {
	st := newStorage(t)
	b := qlite.NewBroker(st)

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	var done atomic.Int32

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error {
		done.Add(1)

		return nil
	}))

	for i := range 5 {
		require.NoError(t, b.Publish(context.Background(), "t", i))
	}

	assert.Eventually(t, func() bool { return done.Load() == 5 }, 3*time.Second, 20*time.Millisecond,
		"consumed %d of 5, rest is waiting for a timed refresh", done.Load())
}

// ErrRetryAfter must wake the poller when the time comes.
func TestBroker_retryAfterWakesPoller(t *testing.T) {
	st := newStorage(t)
	b := qlite.NewBroker(st)

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	var tries atomic.Int32

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error {
		if tries.Add(1) == 1 {
			return qlite.ErrRetryAfter(time.Now().Add(time.Second))
		}

		return nil
	}))

	require.NoError(t, b.Publish(context.Background(), "t", 1))

	assert.Eventually(t, func() bool { return tries.Load() == 2 }, 4*time.Second, 50*time.Millisecond,
		"retry was not picked up without external Poll()")
	assert.Eventually(t, func() bool { return count(t, st, "message_archive") == 1 }, time.Second, 20*time.Millisecond)
}

func TestBroker_failedMessageIsArchivedWithError(t *testing.T) {
	st := newStorage(t)
	b := qlite.NewBroker(st)

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ string) error {
		return errBoom
	}))
	require.NoError(t, b.Publish(context.Background(), "t", "x"))

	require.Eventually(t, func() bool { return count(t, st, "message_archive") == 1 }, 3*time.Second, 20*time.Millisecond)
	assert.Equal(t, 0, count(t, st, "message"))

	var e string

	require.NoError(t, st.DB().QueryRow("SELECT error FROM message_archive").Scan(&e))
	assert.Equal(t, "boom", e)
}

func TestBroker_onSuccessChain(t *testing.T) {
	st := newStorage(t)
	b := qlite.NewBroker(st)

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	got := make(chan string, 1)

	require.NoError(t, qlite.AddConsumer(b, "second", func(_ context.Context, v string) error {
		got <- v

		return nil
	}))
	require.NoError(t, qlite.AddConsumer(b, "first", func(_ context.Context, _ int) error { return nil }))

	require.NoError(t, b.Publish(context.Background(), "first", 1, func(m *qlite.Message) {
		m.PublishOnSuccess("second", "next")
	}))

	select {
	case v := <-got:
		assert.Equal(t, "next", v)
	case <-time.After(3 * time.Second):
		t.Fatal("chained message was not consumed")
	}
}

func TestBroker_publishValidation(t *testing.T) {
	b := qlite.NewBroker(newStorage(t))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error { return nil }))

	require.Error(t, b.Publish(context.Background(), "unknown", 1), "no consumer")
	require.Error(t, b.Publish(context.Background(), "t", "not int"), "wrong payload type")
	require.Error(t, b.Publish(context.Background(), "t", 1, func(m *qlite.Message) {
		m.PublishOnSuccess("unknown", 1)
	}), "invalid on-success message")
	require.Error(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error { return nil }), "duplicate consumer")
	require.Error(t, qlite.AddConsumer(b, "z", func(_ context.Context, _ int) error { return nil },
		func(o *qlite.ConsumerOptions) { o.Concurrency = 0 }), "zero concurrency")
}

// Concurrency limit must hold.
func TestBroker_concurrencyLimit(t *testing.T) {
	b := qlite.NewBroker(newStorage(t))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	var cur, peak, done atomic.Int32

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error {
		n := cur.Add(1)

		for {
			m := peak.Load()
			if n <= m || peak.CompareAndSwap(m, n) {
				break
			}
		}

		time.Sleep(50 * time.Millisecond)
		cur.Add(-1)
		done.Add(1)

		return nil
	}, func(o *qlite.ConsumerOptions) { o.Concurrency = 2 }))

	for i := range 6 {
		require.NoError(t, b.Publish(context.Background(), "t", i))
		b.Poll()
	}

	require.Eventually(t, func() bool { return done.Load() == 6 }, 5*time.Second, 20*time.Millisecond)
	assert.LessOrEqual(t, peak.Load(), int32(2))
}

// Using the broker after Close must not panic.
func TestBroker_publishAfterClose(t *testing.T) {
	b := qlite.NewBroker(newStorage(t))
	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error { return nil }))

	require.NoError(t, b.Close(context.Background()))
	require.NoError(t, b.Close(context.Background()))

	assert.NotPanics(t, func() {
		assert.ErrorIs(t, b.Publish(context.Background(), "t", 1), qlite.ErrClosed)
		b.Poll()
	})
}

type job struct {
	N    int
	Name string
}

// Payloads of follow-up messages are restored from JSON, they must keep their type.
func TestBroker_onSuccessStructPayload(t *testing.T) {
	b := qlite.NewBroker(newStorage(t))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	got := make(chan job, 1)

	require.NoError(t, qlite.AddConsumer(b, "second", func(_ context.Context, v job) error {
		got <- v

		return nil
	}))
	require.NoError(t, qlite.AddConsumer(b, "first", func(_ context.Context, _ int) error { return nil }))
	require.NoError(t, b.Publish(context.Background(), "first", 1, func(m *qlite.Message) {
		m.PublishOnSuccess("second", job{N: 7, Name: "x"})
	}))

	select {
	case v := <-got:
		assert.Equal(t, job{N: 7, Name: "x"}, v)
	case <-time.After(3 * time.Second):
		t.Fatal("chained message was not consumed")
	}
}

// Messages persisted before the consumer is registered (e.g. before restart) are picked up,
// including ones whose previous claim expired (e.g. process crashed mid-processing).
func TestBroker_recoversPersistedMessages(t *testing.T) {
	st := newStorage(t)

	_, err := st.DB().Exec(`INSERT INTO message (topic, payload, started_at, error) VALUES ('t', '1', 0, ''), ('t', '2', 1, '')`)
	require.NoError(t, err)

	b := qlite.NewBroker(st)

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	var done atomic.Int32

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error {
		done.Add(1)

		return nil
	}))

	require.Eventually(t, func() bool { return done.Load() == 2 }, 3*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return count(t, st, "message") == 0 }, time.Second, 20*time.Millisecond)
	assert.Equal(t, 2, count(t, st, "message_archive"))
}

// A live (not expired) claim must not be picked again.
func TestBroker_liveClaimIsNotRepicked(t *testing.T) {
	st := newStorage(t)

	_, err := st.DB().Exec(`INSERT INTO message (topic, payload, started_at, error) VALUES ('t', '1', ?, '')`, time.Now().Unix())
	require.NoError(t, err)

	b := qlite.NewBroker(st)

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	var done atomic.Int32

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error {
		done.Add(1)

		return nil
	}))

	time.Sleep(300 * time.Millisecond)
	assert.Zero(t, done.Load())
}

// Rows with NULLs in nullable columns (e.g. inserted by hand) must stay readable.
func TestBroker_nullColumns(t *testing.T) {
	st := newStorage(t)

	_, err := st.DB().Exec(`INSERT INTO message (topic, payload, header, on_success) VALUES ('t', '1', NULL, NULL)`)
	require.NoError(t, err)

	b := qlite.NewBroker(st)

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	var done atomic.Int32

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error {
		done.Add(1)

		return nil
	}))

	require.Eventually(t, func() bool { return done.Load() == 1 }, 3*time.Second, 20*time.Millisecond)
}

func TestOpen(t *testing.T) {
	st, err := qlite.Open(":memory:")
	require.NoError(t, err)
	assert.Equal(t, 0, count(t, st, "message"))
	assert.Equal(t, 1, st.DB().Stats().MaxOpenConnections)
	require.NoError(t, st.DB().Close())

	// Reopening an existing file keeps data and does not fail on applied migrations.
	path := filepath.Join(t.TempDir(), "q.sqlite")
	st, err = qlite.Open(path)
	require.NoError(t, err)
	_, err = st.DB().Exec(`INSERT INTO message (topic) VALUES ('t')`)
	require.NoError(t, err)
	require.NoError(t, st.DB().Close())

	st, err = qlite.Open(path + "?_pragma=foreign_keys(1)")
	require.NoError(t, err)
	assert.Equal(t, 1, count(t, st, "message"))
	require.NoError(t, st.DB().Close())

	_, err = qlite.Open(filepath.Join(t.TempDir(), "missing", "q.sqlite"))
	require.Error(t, err)
}

func TestBroker_archiveCleanup(t *testing.T) {
	st := newStorage(t)
	b := qlite.NewBroker(st, qlite.WithPollInterval(20*time.Millisecond), qlite.WithArchiveCleanup(3, 20*time.Millisecond))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	var done atomic.Int32

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error {
		done.Add(1)

		return nil
	}))

	for i := range 10 {
		require.NoError(t, b.Publish(context.Background(), "t", i))
	}

	require.Eventually(t, func() bool { return done.Load() == 10 }, 3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return count(t, st, "message_archive") == 3 }, 3*time.Second, 10*time.Millisecond)

	// Newest messages are kept.
	var payloads string

	require.NoError(t, st.DB().QueryRow("SELECT group_concat(payload) FROM (SELECT payload FROM message_archive ORDER BY id)").Scan(&payloads))
	assert.Equal(t, "7,8,9", payloads)
}

func TestBroker_archiveCleanupDisabled(t *testing.T) {
	st := newStorage(t)
	b := qlite.NewBroker(st, qlite.WithPollInterval(20*time.Millisecond), qlite.WithArchiveCleanup(0, time.Millisecond))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, _ int) error { return nil }))

	for i := range 10 {
		require.NoError(t, b.Publish(context.Background(), "t", i))
	}

	require.Eventually(t, func() bool { return count(t, st, "message_archive") == 10 }, 3*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, 10, count(t, st, "message_archive"))
}

// Archive that grew before the limit was introduced is trimmed on start.
func TestBroker_archiveCleanupOnStart(t *testing.T) {
	st := newStorage(t)

	for range 20 {
		_, err := st.DB().Exec(`INSERT INTO message_archive (topic) VALUES ('t')`)
		require.NoError(t, err)
	}

	b := qlite.NewBroker(st, qlite.WithArchiveCleanup(5, time.Hour))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	require.Eventually(t, func() bool { return count(t, st, "message_archive") == 5 }, 3*time.Second, 10*time.Millisecond)
}

// Deleted archive rows must not leave the file mostly empty.
func TestBroker_archiveCleanupVacuums(t *testing.T) {
	st := newStorage(t)

	size := func() (pages, free int64) {
		require.NoError(t, st.DB().QueryRow("PRAGMA page_count").Scan(&pages))
		require.NoError(t, st.DB().QueryRow("PRAGMA freelist_count").Scan(&free))

		return pages, free
	}

	big := strings.Repeat("x", 100<<10)

	for range 40 {
		_, err := st.DB().Exec(`INSERT INTO message_archive (topic, payload) VALUES ('t', ?)`, big)
		require.NoError(t, err)
	}

	before, _ := size()

	b := qlite.NewBroker(st, qlite.WithArchiveCleanup(2, time.Hour))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	require.Eventually(t, func() bool { return count(t, st, "message_archive") == 2 }, 3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		_, free := size()

		return free == 0
	}, 3*time.Second, 10*time.Millisecond)

	after, _ := size()
	assert.Less(t, after, before/5, "file shrank")
}

// Without cleanup there is no vacuum either.
func TestBroker_noVacuumWhenCleanupDisabled(t *testing.T) {
	st := newStorage(t)
	big := strings.Repeat("x", 100<<10)

	for range 40 {
		_, err := st.DB().Exec(`INSERT INTO message_archive (topic, payload) VALUES ('t', ?)`, big)
		require.NoError(t, err)
	}

	_, err := st.DB().Exec(`DELETE FROM message_archive WHERE id > 2`)
	require.NoError(t, err)

	b := qlite.NewBroker(st, qlite.WithPollInterval(10*time.Millisecond), qlite.WithArchiveCleanup(0, time.Millisecond))

	time.Sleep(100 * time.Millisecond)
	require.NoError(t, b.Close(context.Background()))

	var free int64

	require.NoError(t, st.DB().QueryRow("PRAGMA freelist_count").Scan(&free))
	assert.Positive(t, free)
}

func TestBroker_stats(t *testing.T) {
	st := newStorage(t)
	b := qlite.NewBroker(st, qlite.WithArchiveCleanup(0, time.Hour))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	release := make(chan struct{})
	started := make(chan struct{}, 1)

	require.NoError(t, qlite.AddConsumer(b, "t", func(_ context.Context, v int) error {
		if v == 0 {
			started <- struct{}{}

			<-release
		}

		return nil
	}))

	s, err := b.Stats(context.Background())
	require.NoError(t, err)
	assert.Zero(t, s.Pending+s.Running+s.Archived)
	assert.Positive(t, s.FileBytes)

	// First message blocks the only consumer slot, so the other two stay pending.
	require.NoError(t, b.Publish(context.Background(), "t", 0))
	<-started

	require.NoError(t, b.Publish(context.Background(), "t", 1))
	require.NoError(t, b.Publish(context.Background(), "t", 2))

	s, err = b.Stats(context.Background())
	require.NoError(t, err)
	assert.Equal(t, qlite.Stats{Pending: 2, Running: 1, FileBytes: s.FileBytes, FreeBytes: s.FreeBytes}, s)

	close(release)

	require.Eventually(t, func() bool {
		s, err := b.Stats(context.Background())

		return err == nil && s.Archived == 3 && s.Pending == 0 && s.Running == 0
	}, 3*time.Second, 10*time.Millisecond)
}
