package sanecache

import "testing"

// BenchmarkSizeQueries measures the cost of reading sizes with many shards.
func BenchmarkSizeQueries(b *testing.B) {
	c := New(Options[int, int]{Shards: 64, DisableCleanup: true})
	defer c.Close()
	for i := range 256 {
		_ = c.SetWithCost(i, i, 1)
	}
	b.Run("Len", func(b *testing.B) {
		for range b.N {
			_ = c.Len()
		}
	})
	b.Run("Bytes", func(b *testing.B) {
		for range b.N {
			_ = c.Bytes()
		}
	})
	b.Run("Stats", func(b *testing.B) {
		for range b.N {
			_ = c.Stats()
		}
	})
}
