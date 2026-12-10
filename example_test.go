package qlite_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/bool64/qlite"
)

func Example() {
	dir, _ := os.MkdirTemp("", "qlite")
	defer os.RemoveAll(dir)

	// Dedicated SQLite file with a single connection, tables are created by migrations.
	st, err := qlite.Open(filepath.Join(dir, "queue.sqlite"))
	if err != nil {
		panic(err)
	}

	b := qlite.NewBroker(st)
	defer b.Close(context.Background())

	done := make(chan struct{})

	// Register consumers at startup, payload type is enforced on Publish.
	_ = qlite.AddConsumer(b, "greet", func(_ context.Context, name string) error {
		fmt.Println("hello,", name)
		close(done)

		return nil
	}, func(o *qlite.ConsumerOptions) { o.Concurrency = 4 })

	_ = b.Publish(context.Background(), "greet", "world")

	<-done

	// Output: hello, world
}
