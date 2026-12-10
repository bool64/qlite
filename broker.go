package qlite

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/bool64/ctxd"
	"github.com/bool64/sqluct"
)

const (
	messageTable = "message"
	archiveTable = "message_archive"
)

// UnixTime is a unix timestamp in seconds, zero value means "not set".
type UnixTime int64

type message struct {
	ID          int                            `db:"id,omitempty" json:"id,omitempty"`
	CreatedAt   UnixTime                       `db:"created_at" json:"created_at,omitzero" title:"Created at"`
	TryAfter    UnixTime                       `db:"try_after" json:"try_after,omitempty" title:"Try after"`
	StartedAt   UnixTime                       `db:"started_at" json:"started_at,omitempty" title:"Started at" description:"Consumption start, can not be picked again"`
	ProcessedAt UnixTime                       `db:"processed_at" json:"processed_at,omitempty" title:"Processed at" description:"Processed message does not need to be consumed."`
	Header      sqluct.JSON[map[string]string] `db:"header" json:"header,omitzero"`
	Elapsed     float64                        `db:"elapsed" json:"elapsed,omitempty" title:"Elapsed time in seconds"`
	Topic       string                         `db:"topic" json:"topic" title:"Topic" required:"true"`
	Error       string                         `db:"error" json:"error,omitempty" title:"Error message"`
	Tries       int                            `db:"tries" json:"tries,omitempty" title:"Tries count"`
	OnSuccess   sqluct.JSON[[]Message]         `db:"on_success" json:"on_success,omitzero" title:"Publish these messages after successful processing"`
}

// Message is a queue message with an untyped payload, it is used for publishing.
type Message struct {
	message
	Payload sqluct.JSON[any] `db:"payload" json:"payload,omitzero" title:"Val"`
}

// MessageOf is a queue message with a payload of type V, it is used for consuming.
type MessageOf[V any] struct {
	message
	Payload sqluct.JSON[V] `db:"payload" json:"payload,omitzero" title:"Val"`
}

// MakeMessage creates a message for the topic.
func MakeMessage(topic string, payloadValue any) Message {
	m := Message{}
	m.Topic = topic
	m.Payload.Val = payloadValue

	return m
}

// PublishOnSuccess adds a message to be published atomically when this message is processed successfully.
func (m *Message) PublishOnSuccess(topic string, payloadValue any) {
	m.OnSuccess.Val = append(m.OnSuccess.Val, MakeMessage(topic, payloadValue))
}

// Errors returned by the broker.
var (
	// ErrClosed is returned when publishing to a closed broker.
	ErrClosed = errors.New("qlite: broker is closed")
	// ErrNoConsumer is returned when publishing to a topic without a consumer.
	ErrNoConsumer = errors.New("qlite: no consumer for topic")
	// ErrInvalidPayload is returned when payload type does not match the consumer.
	ErrInvalidPayload = errors.New("qlite: invalid payload type")
	// ErrConsumerExists is returned when adding a second consumer to a topic.
	ErrConsumerExists = errors.New("qlite: consumer already exists")
	// ErrInvalidConcurrency is returned when consumer concurrency is not positive.
	ErrInvalidConcurrency = errors.New("qlite: concurrency must be positive")
)

// ErrRetryAfter can be returned by a consumer to retry the message at the given time.
type ErrRetryAfter time.Time

func (e ErrRetryAfter) Error() string {
	return "retry after: " + time.Time(e).Format(time.RFC3339)
}

// ConsumerOptions configures a consumer.
type ConsumerOptions struct {
	// Concurrency is a max number of messages processed in parallel, default 1.
	Concurrency int
	// StartExpire is a time after which a started but never finished message
	// (e.g. process crashed) is picked again, default 1 hour.
	StartExpire time.Duration
}

type consumer struct {
	poll   func(ctx context.Context, b *Broker, topic string) (int, error)
	assert func(payload any, topic string) error
}

type consumerOf[V any] struct {
	consume     func(ctx context.Context, v V) error
	sem         chan struct{}
	startExpire int64
}

func (c consumerOf[V]) assertType(payload any, topic string) error {
	if _, ok := payload.(V); ok {
		return nil
	}

	var v V

	return fmt.Errorf("%w: topic %s, expected %T, received %T", ErrInvalidPayload, topic, v, payload)
}

// pollOnce claims up to the number of free slots and starts consumers, returns the number of claimed messages.
func (c consumerOf[V]) pollOnce(ctx context.Context, b *Broker, topic string) (int, error) {
	free := cap(c.sem) - len(c.sem) // Only the poll loop adds to sem, so this can only grow concurrently.
	if free == 0 {
		return 0, nil // Finishing consumer wakes the loop.
	}

	now := time.Now().Unix()

	q := b.st.SelectStmt(messageTable, MessageOf[V]{}).
		Where(b.ref.Fmt("%s = ? AND %s <= ? AND %s <= ? AND %s = 0",
			&b.r.Topic, &b.r.TryAfter, &b.r.StartedAt, &b.r.ProcessedAt), topic, now, now-c.startExpire).
		OrderByClause(b.ref.Fmt("%s ASC", &b.r.ID)).
		Limit(uint64(free)) //nolint:gosec // Free is positive here.

	var msgs []MessageOf[V]

	if err := b.st.Select(ctx, q, &msgs); err != nil {
		return 0, err
	}

	claimed := 0

	for _, msg := range msgs {
		// Compare-and-swap on started_at, so the message can not be claimed twice.
		res, err := b.st.Exec(ctx, b.st.UpdateStmt(messageTable, nil).
			Set(b.ref.Col(&b.r.StartedAt), now).
			Set(b.ref.Col(&b.r.Tries), msg.Tries+1).
			Where(b.ref.Fmt("%s = ? AND %s = ?", &b.r.ID, &b.r.StartedAt), msg.ID, msg.StartedAt))
		if err != nil {
			return claimed, err
		}

		if aff, err := res.RowsAffected(); err != nil {
			return claimed, err
		} else if aff == 0 {
			continue
		}

		msg.StartedAt = UnixTime(now)
		msg.Tries++
		claimed++

		c.sem <- struct{}{}

		b.wg.Add(1)

		go c.consumeOnce(context.WithoutCancel(ctx), b, msg)
	}

	return claimed, nil
}

func (c consumerOf[V]) consumeOnce(ctx context.Context, b *Broker, msg MessageOf[V]) {
	defer func() {
		<-c.sem
		b.wg.Done()
		b.Poll() // There is a free slot now, there may be more work.
	}()

	// Handlers are not canceled by Close, Close waits for them instead.
	start := time.Now()
	err := c.consume(ctx, msg.Payload.Val)

	msg.Elapsed += time.Since(start).Seconds()

	if err != nil {
		msg.Error = err.Error()
	}

	var er ErrRetryAfter

	if errors.As(err, &er) {
		msg.StartedAt = 0
		msg.TryAfter = UnixTime(time.Time(er).Unix())

		b.logError(ctx, b.update(ctx, msg.ID, msg))

		return
	}

	msg.ProcessedAt = UnixTime(time.Now().Unix())
	id := msg.ID
	msg.ID = 0

	// Archive, delete and follow-up publishing are atomic: either all happen or message is retried after expiry.
	b.logError(ctx, b.st.InTx(ctx, func(ctx context.Context) error {
		if err == nil {
			for _, cb := range msg.OnSuccess.Val {
				cb.CreatedAt = UnixTime(time.Now().Unix())

				if err := b.insert(ctx, messageTable, cb); err != nil {
					return err
				}
			}
		}

		if err := b.insert(ctx, archiveTable, msg); err != nil {
			return err
		}

		_, err := b.st.Exec(ctx, b.st.DeleteStmt(messageTable).Where(b.ref.Fmt("%s = ?", &b.r.ID), id))

		return err
	}))
}

func (b *Broker) insert(ctx context.Context, table string, msg any) error {
	_, err := b.st.Exec(ctx, b.st.InsertStmt(table, msg))

	return err
}

func (b *Broker) update(ctx context.Context, id int, msg any) error {
	_, err := b.st.Exec(ctx, b.st.UpdateStmt(messageTable, msg).Where(b.ref.Fmt("%s = ?", &b.r.ID), id))

	return err
}

// AddConsumer registers a consumer of topic, there can be only one consumer per topic.
// Payload type V is enforced on Publish.
func AddConsumer[V any](b *Broker, topic string, consume func(ctx context.Context, v V) error, options ...func(o *ConsumerOptions)) error {
	opts := ConsumerOptions{
		Concurrency: 1,
		StartExpire: time.Hour,
	}

	for _, o := range options {
		o(&opts)
	}

	if opts.Concurrency <= 0 {
		return fmt.Errorf("%w: topic %s", ErrInvalidConcurrency, topic)
	}

	c := consumerOf[V]{
		consume:     consume,
		sem:         make(chan struct{}, opts.Concurrency),
		startExpire: int64(opts.StartExpire.Seconds()),
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if _, ok := b.consumers[topic]; ok {
		return fmt.Errorf("%w: topic %s", ErrConsumerExists, topic)
	}

	b.consumers[topic] = consumer{poll: c.pollOnce, assert: c.assertType}

	b.Poll() // Pick up messages persisted before restart.

	return nil
}

// Broker is a message queue backed by SQLite, it is meant for a single process.
//
// Delivery is at-least-once: a message is re-delivered if the process dies mid-processing.
type Broker struct {
	// Logger is optional, use WithLogger to set.
	Logger ctxd.Logger

	// PollInterval is a fallback interval for picking up messages that have no wake-up signal,
	// e.g. expired started messages, default 1 minute.
	PollInterval time.Duration

	// ArchiveLimit is a number of newest processed messages kept in message_archive, default 10000,
	// zero or negative disables cleanup (and automatic vacuum). Use WithArchiveCleanup to set.
	ArchiveLimit int

	// ArchiveCleanupInterval is a minimum time between archive cleanups, default 1 hour.
	ArchiveCleanupInterval time.Duration

	st  *sqluct.Storage
	r   *Message
	ref *sqluct.Referencer

	mu        sync.Mutex
	consumers map[string]consumer

	wake   chan struct{}
	ctx    context.Context //nolint:containedctx // Broker lifetime.
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// WithLogger sets broker logger.
func WithLogger(l ctxd.Logger) func(b *Broker) {
	return func(b *Broker) { b.Logger = l }
}

// WithPollInterval sets fallback poll interval.
func WithPollInterval(d time.Duration) func(b *Broker) {
	return func(b *Broker) { b.PollInterval = d }
}

// WithArchiveCleanup keeps only limit newest messages in the archive, checking at most once per every.
// Zero limit disables cleanup, so the archive grows forever.
func WithArchiveCleanup(limit int, every time.Duration) func(b *Broker) {
	return func(b *Broker) {
		b.ArchiveLimit = limit
		b.ArchiveCleanupInterval = every
	}
}

// NewBroker creates a broker and starts polling, storage must have Migrations applied.
func NewBroker(storage *sqluct.Storage, options ...func(b *Broker)) *Broker {
	b := &Broker{
		Logger:       ctxd.NoOpLogger{},
		PollInterval: time.Minute,

		ArchiveLimit:           10000,
		ArchiveCleanupInterval: time.Hour,
		st:                     storage,
		r:                      &Message{},
		ref:                    storage.MakeReferencer(),
		consumers:              make(map[string]consumer),
		wake:                   make(chan struct{}, 1),
	}

	for _, o := range options {
		o(b)
	}

	b.ctx, b.cancel = context.WithCancel(context.Background())
	b.ref.AddTableAlias(b.r, messageTable)

	b.wg.Add(1)

	go b.loop()

	return b
}

func (b *Broker) validate(msg Message) error {
	b.mu.Lock()
	c, ok := b.consumers[msg.Topic]
	b.mu.Unlock()

	if !ok {
		return fmt.Errorf("%w: topic %s", ErrNoConsumer, msg.Topic)
	}

	if err := c.assert(msg.Payload.Val, msg.Topic); err != nil {
		return err
	}

	for _, cb := range msg.OnSuccess.Val {
		if err := b.validate(cb); err != nil {
			return err
		}
	}

	return nil
}

// Publish adds a message to the topic, it is validated against registered consumers.
func (b *Broker) Publish(ctx context.Context, topic string, payloadValue any, options ...func(msg *Message)) error {
	if b.ctx.Err() != nil {
		return ErrClosed
	}

	msg := Message{}

	for _, opt := range options {
		opt(&msg)
	}

	msg.Topic = topic
	msg.Payload.Val = payloadValue
	msg.CreatedAt = UnixTime(time.Now().Unix())

	if err := b.validate(msg); err != nil {
		return err
	}

	if err := b.insert(ctx, messageTable, msg); err != nil {
		return err
	}

	b.Poll()

	return nil
}

// Poll asks the broker to check for new messages, it never blocks and is safe to call at any time.
func (b *Broker) Poll() {
	select {
	case b.wake <- struct{}{}:
	default: // Wake-up is already pending, the poller will see all committed messages.
	}
}

func (b *Broker) loop() {
	defer b.wg.Done()

	var lastCleanup time.Time

	for {
		for b.pollAll() {
		}

		// Cleanup piggybacks on polling, so it is checked at least every PollInterval.
		if b.ArchiveLimit > 0 && time.Since(lastCleanup) >= b.ArchiveCleanupInterval {
			lastCleanup = time.Now()

			b.logError(b.ctx, b.cleanupArchive())
		}

		select {
		case <-b.ctx.Done():
			return
		case <-b.wake:
		case <-time.After(b.nextWake()):
		}

		if b.ctx.Err() != nil {
			return
		}
	}
}

// pollAll polls every topic and reports whether anything was claimed.
func (b *Broker) pollAll() (claimed bool) {
	b.mu.Lock()
	topics := maps.Clone(b.consumers)
	b.mu.Unlock()

	for topic, c := range topics {
		if b.ctx.Err() != nil {
			return false
		}

		n, err := c.poll(b.ctx, b, topic)
		b.logError(b.ctx, err)

		claimed = claimed || n > 0
	}

	return claimed
}

// Auto-vacuum thresholds: DELETE does not shrink SQLite file, so after cleanup the file is vacuumed
// if at least half of it is free pages (it would shrink twice or more) and it is big enough to care.
const (
	vacuumMinFreeRatio = 0.5
	vacuumMinBytes     = 1 << 20
)

// cleanupArchive deletes all but ArchiveLimit newest archived messages and vacuums the database if it is mostly empty.
func (b *Broker) cleanupArchive() error {
	if _, err := b.st.Exec(b.ctx, sqluct.Stmt(
		"DELETE FROM message_archive WHERE id <= (SELECT id FROM message_archive ORDER BY id DESC LIMIT 1 OFFSET ?)",
		b.ArchiveLimit)); err != nil {
		return err
	}

	pages, free, pageSize, err := b.pageStats(b.ctx)
	if err != nil {
		return err
	}

	if pages == 0 || pages*pageSize < vacuumMinBytes || float64(free)/float64(pages) < vacuumMinFreeRatio {
		return nil
	}

	// With a single connection this blocks other statements until done, fine for a queue-sized database.
	_, err = b.st.Exec(b.ctx, sqluct.Stmt("VACUUM"))

	return err
}

func (b *Broker) pageStats(ctx context.Context) (pages, free, pageSize int64, err error) {
	for pragma, dst := range map[string]*int64{"page_count": &pages, "freelist_count": &free, "page_size": &pageSize} {
		if err = b.st.DB().QueryRowContext(ctx, "PRAGMA "+pragma).Scan(dst); err != nil {
			return 0, 0, 0, err
		}
	}

	return pages, free, pageSize, nil
}

// Stats is a snapshot of the queue state.
type Stats struct {
	// Pending is a number of messages waiting to be consumed, including ones scheduled for retry.
	Pending int64
	// Running is a number of messages that are being consumed (or were, if the process died, until StartExpire).
	Running int64
	// Archived is a number of processed messages kept in the archive.
	Archived int64
	// FileBytes is a size of the database file.
	FileBytes int64
	// FreeBytes is a part of the file that is free for reuse, it is returned to the filesystem by VACUUM.
	FreeBytes int64
}

// Stats returns queue counters and database file size, it is cheap enough to be called on every metrics scrape.
func (b *Broker) Stats(ctx context.Context) (Stats, error) {
	var s Stats

	err := b.st.DB().QueryRowContext(ctx, `SELECT
		COALESCE(SUM(started_at = 0), 0),
		COALESCE(SUM(started_at > 0), 0)
		FROM message WHERE processed_at = 0`).Scan(&s.Pending, &s.Running)
	if err != nil {
		return Stats{}, err
	}

	if err = b.st.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM message_archive").Scan(&s.Archived); err != nil {
		return Stats{}, err
	}

	pages, free, pageSize, err := b.pageStats(ctx)
	if err != nil {
		return Stats{}, err
	}

	s.FileBytes, s.FreeBytes = pages*pageSize, free*pageSize

	return s, nil
}

// nextWake is time until the earliest scheduled retry, but not later than PollInterval.
func (b *Broker) nextWake() time.Duration {
	var next int64

	err := b.st.DB().QueryRowContext(b.ctx,
		"SELECT COALESCE(MIN(try_after), 0) FROM message WHERE processed_at = 0 AND started_at = 0 AND try_after > ?",
		time.Now().Unix()).Scan(&next)
	b.logError(b.ctx, err)

	if d := time.Until(time.Unix(next, 0)); next > 0 && d < b.PollInterval {
		return max(d, 0)
	}

	return b.PollInterval
}

// Close stops polling and waits for running consumers, publishing after Close returns ErrClosed.
func (b *Broker) Close(ctx context.Context) error {
	b.cancel()

	done := make(chan struct{})

	go func() {
		b.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Broker) logError(ctx context.Context, err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		b.Logger.Error(ctx, "qlite failed", "error", err)
	}
}
