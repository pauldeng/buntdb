package buntdb

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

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
