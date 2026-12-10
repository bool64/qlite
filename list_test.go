package qlite_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/bool64/qlite"
	"github.com/bool64/sqluct"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seed(t *testing.T) (*qlite.Broker, *sqluct.Storage) {
	t.Helper()

	st := newStorage(t)
	b := qlite.NewBroker(st, qlite.WithArchiveCleanup(0, 0))

	t.Cleanup(func() { require.NoError(t, b.Close(context.Background())) })

	// 25 archived messages, topic a/b alternate, every 5th failed.
	for i := range 25 {
		topic, errText := "a", ""
		if i%2 == 1 {
			topic = "b"
		}

		if i%5 == 0 {
			errText = "failed"
		}

		_, err := st.DB().Exec(`INSERT INTO message_archive (topic, payload, error, processed_at) VALUES (?, ?, ?, 1)`,
			topic, fmt.Sprintf(`{"n":%d}`, i), errText)
		require.NoError(t, err)
	}

	// Pending and running.
	_, err := st.DB().Exec(`INSERT INTO message (topic, payload, started_at) VALUES ('a', '1', 0), ('a', '2', 5), ('b', '3', 0)`)
	require.NoError(t, err)

	return b, st
}

func listAll(t *testing.T, b *qlite.Broker, opts qlite.ListOptions) []qlite.Message {
	t.Helper()

	var all []qlite.Message

	for range 100 {
		p, err := b.List(context.Background(), opts)
		require.NoError(t, err)

		all = append(all, p.Messages...)

		if p.Next == 0 {
			return all
		}

		opts.Before = p.Next
	}

	t.Fatal("pagination does not end")

	return nil
}

func TestBroker_listPagination(t *testing.T) {
	b, _ := seed(t)

	// Every message exactly once, newest first, across pages.
	all := listAll(t, b, qlite.ListOptions{Archived: true, Limit: 4})
	require.Len(t, all, 25)

	for i := 1; i < len(all); i++ {
		require.Less(t, all[i].ID, all[i-1].ID)
	}

	// Exact page boundary: no phantom empty trailing page.
	p, err := b.List(context.Background(), qlite.ListOptions{Archived: true, Limit: 25})
	require.NoError(t, err)
	assert.Len(t, p.Messages, 25)
	assert.Zero(t, p.Next)

	// Payload is decoded.
	assert.Equal(t, map[string]any{"n": float64(24)}, all[0].Payload.Val)
}

func TestBroker_listFilters(t *testing.T) {
	b, _ := seed(t)

	a := listAll(t, b, qlite.ListOptions{Archived: true, Topic: "a", Limit: 5})
	assert.Len(t, a, 13)

	for _, m := range a {
		assert.Equal(t, "a", m.Topic)
	}

	// Failed: i = 0, 5, 10, 15, 20.
	failed := listAll(t, b, qlite.ListOptions{Archived: true, FailedOnly: true})
	assert.Len(t, failed, 5)

	failedB := listAll(t, b, qlite.ListOptions{Archived: true, FailedOnly: true, Topic: "b"})
	assert.Len(t, failedB, 2) // 5, 15.

	// Pending and running are separate from the archive.
	pending := listAll(t, b, qlite.ListOptions{})
	assert.Len(t, pending, 3)

	pendingB := listAll(t, b, qlite.ListOptions{Topic: "b"})
	assert.Len(t, pendingB, 1)

	// Unknown topic and limit clamping.
	empty, err := b.List(context.Background(), qlite.ListOptions{Topic: "none", Archived: true})
	require.NoError(t, err)
	assert.Empty(t, empty.Messages)
	assert.Zero(t, empty.Next)

	p, err := b.List(context.Background(), qlite.ListOptions{Archived: true, Limit: -1})
	require.NoError(t, err)
	assert.Len(t, p.Messages, 25)
}

// New messages arriving between page requests must not shift pages.
func TestBroker_listStableCursor(t *testing.T) {
	b, st := seed(t)

	first, err := b.List(context.Background(), qlite.ListOptions{Archived: true, Limit: 10})
	require.NoError(t, err)
	require.NotZero(t, first.Next)

	for range 5 {
		_, err = st.DB().Exec(`INSERT INTO message_archive (topic, payload, processed_at) VALUES ('a', '{}', 1)`)
		require.NoError(t, err)
	}

	second, err := b.List(context.Background(), qlite.ListOptions{Archived: true, Limit: 10, Before: first.Next})
	require.NoError(t, err)
	require.Len(t, second.Messages, 10)
	assert.Equal(t, first.Messages[9].ID-1, second.Messages[0].ID)
}
