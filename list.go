package qlite

import "context"

const (
	defaultListLimit = 50
	maxListLimit     = 1000
)

// ListOptions selects messages for List.
type ListOptions struct {
	// Topic limits results to one topic, empty means all topics.
	Topic string

	// Archived lists processed messages from the archive, otherwise pending and running messages are listed.
	Archived bool

	// FailedOnly limits archived messages to ones with error, it has no effect on non-archived listing.
	FailedOnly bool

	// Before is a cursor: only messages with ID less than this are returned, zero starts from the newest.
	Before int

	// Limit is a page size, default 50, max 1000.
	Limit int
}

// Page is a result of List.
type Page struct {
	// Messages are ordered from newest to oldest.
	Messages []Message

	// Next is the value for ListOptions.Before to get the following page, zero if there are no more messages.
	Next int
}

// List returns a page of messages, newest first. It is read-only and uses keyset pagination, so pages stay
// stable while new messages arrive.
//
// Pending and archived messages have independent ids, so they are listed separately.
// Archive only has messages that were not trimmed by archive cleanup.
func (b *Broker) List(ctx context.Context, opts ListOptions) (Page, error) {
	if opts.Limit <= 0 {
		opts.Limit = defaultListLimit
	}

	opts.Limit = min(opts.Limit, maxListLimit)

	table := messageTable
	if opts.Archived {
		table = archiveTable
	}

	q := b.st.SelectStmt(table, Message{}).OrderBy("id DESC").Limit(uint64(opts.Limit) + 1) //nolint:gosec // Limit is positive.

	if opts.Topic != "" {
		q = q.Where("topic = ?", opts.Topic)
	}

	if opts.Archived && opts.FailedOnly {
		q = q.Where("error <> ''")
	}

	if !opts.Archived {
		q = q.Where("processed_at = 0")
	}

	if opts.Before > 0 {
		q = q.Where("id < ?", opts.Before)
	}

	var msgs []Message

	if err := b.st.Select(ctx, q, &msgs); err != nil {
		return Page{}, err
	}

	p := Page{Messages: msgs}

	if len(msgs) > opts.Limit {
		p.Messages = msgs[:opts.Limit]
		p.Next = p.Messages[opts.Limit-1].ID
	}

	return p, nil
}
