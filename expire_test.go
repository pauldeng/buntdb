package buntdb

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestTickExpireBatches checks that one tick deletes more expired items than one batch holds, in the
// memory and in the file, and keeps the live items.
func TestTickExpireBatches(t *testing.T) {
	old := tickInterval
	tickInterval = 0
	defer func() { tickInterval = old }()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	n := 2*expireBatch + 7
	if err := db.Update(func(tx *Tx) error {
		for i := range n {
			if _, _, err := tx.Set("k"+strconv.Itoa(i), "v", &SetOptions{Expires: true, TTL: time.Millisecond}); err != nil {
				return err
			}
		}
		_, _, err := tx.Set("live", "1", &SetOptions{Expires: true, TTL: time.Hour})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if db.tick(func(*os.File) error { return nil }) {
		t.Fatal("tick reports a closed database")
	}
	length := func(db *DB) int {
		var l int
		_ = db.View(func(tx *Tx) error { l, _ = tx.Len(); return nil })
		return l
	}
	if l := length(db); l != 1 {
		t.Fatalf("len %d after the tick, want 1", l)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// The file has the deletes: a load finds only the live item, also with the expired items
	// still in the future of the load (the deletes come after the sets).
	db, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if l := length(db); l != 1 {
		t.Fatalf("len %d after the load, want 1", l)
	}
}

// TestExpiryUsesWallClock checks that Set and a load give deadlines without a
// monotonic reading, so that the expires tree has one order and a reopen keeps
// the same expiry decisions.
func TestExpiryUsesWallClock(t *testing.T) {
	db := manualTickDB(t, false)
	if err := db.Update(func(tx *Tx) error {
		_, _, err := tx.Set("set", "v", &SetOptions{Expires: true, TTL: time.Hour})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var cmd []byte
	cmd = (&dbItem{key: "ae", val: "v", opts: &dbItemOpts{ex: true, exat: time.Now().Add(time.Hour)}}).writeSetTo(cmd)
	cmd = append(cmd, "*5\r\n$3\r\nset\r\n$6\r\nlegacy\r\n$1\r\nv\r\n$2\r\nex\r\n$4\r\n3600\r\n"...)
	if err := db.Load(bytes.NewReader(cmd)); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"set", "ae", "legacy"} {
		item := db.get(k)
		if item == nil || strings.Contains(item.opts.exat.String(), " m=") {
			t.Fatalf("%s: deadline has a monotonic reading or is missing: %v", k, item)
		}
	}
}

// TestTickStopsWithoutProgress checks that a tick ends when a full batch deletes
// nothing: here the expires tree holds due items that are not in the keys tree.
func TestTickStopsWithoutProgress(t *testing.T) {
	db := manualTickDB(t, false)
	past := time.Now().Add(-time.Hour)
	for i := range 2 * expireBatch {
		db.exps.Set(&dbItem{key: "orphan" + strconv.Itoa(i), opts: &dbItemOpts{ex: true, exat: past}})
	}
	done := make(chan bool, 1)
	go func() { done <- db.tick(func(*os.File) error { return nil }) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("tick did not end")
	}
}

// TestLoadFarExpiryKeepsDeadline checks that a load keeps an "ae" time that is more
// than about 292 years away (Sub saturates there).
func TestLoadFarExpiryKeepsDeadline(t *testing.T) {
	db := manualTickDB(t, false)
	far := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
	cmd := (&dbItem{key: "k", val: "v", opts: &dbItemOpts{ex: true, exat: far}}).writeSetTo(nil)
	if err := db.Load(bytes.NewReader(cmd)); err != nil {
		t.Fatal(err)
	}
	if got := db.get("k").opts.exat.Unix(); got != far.Unix() {
		t.Fatalf("loaded deadline %d, want %d", got, far.Unix())
	}
}

// TestOpenRewritesLegacyEx checks that Open writes an "ex" record again as an "ae"
// record, so that a later change of the file modified time does not move its deadline.
func TestOpenRewritesLegacyEx(t *testing.T) {
	old := tickInterval
	tickInterval = 0
	defer func() { tickInterval = old }()
	path := filepath.Join(t.TempDir(), "x.db")
	rec := "*5\r\n$3\r\nset\r\n$1\r\nk\r\n$1\r\nv\r\n$2\r\nex\r\n$4\r\n3600\r\n"
	if err := os.WriteFile(path, []byte(rec), 0600); err != nil {
		t.Fatal(err)
	}
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte("\r\nex\r\n")) || !bytes.Contains(b, []byte("\r\nae\r\n")) {
		t.Fatalf("file after open: %q", b)
	}
}
