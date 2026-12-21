package buntdb

import (
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkTickExpire measures one background tick that removes n items that expired at the same
// time, and the longest wait of one concurrent reader (the broker thread) during that tick. Set BUNTDB_EXPIRE_N to change n.
func BenchmarkTickExpire(b *testing.B) {
	n := 7000
	if v := os.Getenv("BUNTDB_EXPIRE_N"); v != "" {
		n, _ = strconv.Atoi(v)
	}
	old := tickInterval
	tickInterval = 0
	defer func() { tickInterval = old }()
	db, err := Open(filepath.Join(b.TempDir(), "x.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, _, err := tx.Set("live", "1", nil)
		return err
	}); err != nil {
		b.Fatal(err)
	}
	var tickTotal, maxReadTotal time.Duration
	for b.Loop() {
		b.StopTimer()
		if err := db.Update(func(tx *Tx) error {
			for i := range n {
				if _, _, err := tx.Set("k"+strconv.Itoa(i), "v", &SetOptions{Expires: true, TTL: time.Millisecond}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
		var stop atomic.Bool
		var maxRead atomic.Int64
		var wg sync.WaitGroup
		{ // one reader, like the broker thread
			wg.Go(func() {
				for !stop.Load() {
					t := time.Now()
					_ = db.View(func(tx *Tx) error { _, err := tx.Get("live"); return err })
					d := int64(time.Since(t))
					for {
						m := maxRead.Load()
						if d <= m || maxRead.CompareAndSwap(m, d) {
							break
						}
					}
				}
			})
		}
		time.Sleep(time.Millisecond)
		b.StartTimer()
		t := time.Now()
		db.tick(func(*os.File) error { return nil })
		tickTotal += time.Since(t)
		b.StopTimer()
		stop.Store(true)
		wg.Wait()
		maxReadTotal += time.Duration(maxRead.Load())
		b.StartTimer()
	}
	b.ReportMetric(float64(tickTotal.Microseconds())/float64(b.N)/1000, "tick-ms")
	b.ReportMetric(float64(maxReadTotal.Microseconds())/float64(b.N)/1000, "maxread-ms")
	if err := db.View(func(tx *Tx) error {
		if n, _ := tx.Len(); n != 1 {
			b.Fatalf("len %d after the tick", n)
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}
