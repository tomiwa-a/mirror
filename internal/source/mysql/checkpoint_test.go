package mysql

import (
	"context"
	"path/filepath"
	"testing"
)

func TestCheckpointRoundTrip(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "ckpt.db")

	c, err := openCheckpoint(path, "db-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := c.Load(ctx); ok || err != nil {
		t.Fatalf("empty store: ok=%v err=%v", ok, err)
	}

	first := saved{Position: gtidPosition("uuid:1-5"), File: "mysql-bin.000002", Offset: 900}
	second := saved{Position: gtidPosition("uuid:1-9"), File: "mysql-bin.000003", Offset: 120}
	for _, s := range []saved{first, second} {
		if err := c.Save(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	c.Close()

	c, err = openCheckpoint(path, "db-a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, ok, err := c.Load(ctx)
	if err != nil || !ok || got != second {
		t.Fatalf("after reopen: %+v ok=%v err=%v, want %+v", got, ok, err, second)
	}
}

func TestCheckpointKeysAreIndependent(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "ckpt.db")

	a, _ := openCheckpoint(path, "a")
	defer a.Close()
	b, _ := openCheckpoint(path, "b")
	defer b.Close()

	a.Save(ctx, saved{Position: filePosition("f", 1)})
	if _, ok, _ := b.Load(ctx); ok {
		t.Fatal("source b saw source a's checkpoint")
	}
}
