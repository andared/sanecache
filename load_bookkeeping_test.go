package sanecache

import (
	"testing"
	"time"
)

func TestLoadRecheckReadsClockAfterRegistering(t *testing.T) {
	c := New(Options[string, int]{TTL: time.Second, DisableCleanup: true})
	defer c.Close()
	advance := manualClock(c)
	if err := c.Set("k", 42); err != nil {
		t.Fatalf("Set: %v", err)
	}

	s := c.core.shardFor("k")
	clockCalled := false
	clock := func() int64 {
		s.mu.RLock()
		registered := len(s.loads["k"])
		s.mu.RUnlock()
		if registered != 1 {
			t.Fatalf("clock read with %d registered loads; want 1", registered)
		}
		clockCalled = true
		advance(2 * time.Second)

		return c.core.now()
	}

	token, _, status := s.beginLoadUnlessCached("k", clock, nil)
	if !clockCalled || token == nil || status != StatusMiss {
		t.Fatalf("recheck = token %v, status %v, clock called %v; want a new load after expiry", token, status, clockCalled)
	}
	if !token.valid.Load() {
		t.Fatal("an expired cached entry invalidated the new load")
	}
	s.endLoad("k", token)
}

func TestLoadRecheckCleansUpOrKeepsTheToken(t *testing.T) {
	c := New(Options[string, int]{TTL: time.Minute, NegativeTTL: time.Minute})
	defer c.Close()
	if err := c.Set("hit", 42); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := c.SetNegative("negative"); err != nil {
		t.Fatalf("SetNegative: %v", err)
	}

	for _, tc := range []struct {
		key        string
		accept     func(int) bool
		wantStatus Status
		wantToken  bool
	}{
		{"hit", nil, StatusHit, false},
		{"negative", nil, StatusNegative, false},
		{"hit", func(int) bool { return false }, StatusMiss, true},
	} {
		s := c.core.shardFor(tc.key)
		token, value, status := s.beginLoadUnlessCached(tc.key, c.core.now, tc.accept)
		if status != tc.wantStatus || (token != nil) != tc.wantToken {
			t.Fatalf("%s: token %v, value %v, status %v; want token %v and status %v", tc.key, token, value, status, tc.wantToken, tc.wantStatus)
		}
		s.mu.RLock()
		registered := len(s.loads[tc.key])
		s.mu.RUnlock()
		if tc.wantToken {
			if registered != 1 || !token.valid.Load() {
				t.Fatalf("%s: registered = %d; want one valid load", tc.key, registered)
			}
			s.endLoad(tc.key, token)
		} else if registered != 0 {
			t.Fatalf("%s: cached answer left %d registered loads", tc.key, registered)
		}
	}
}

func TestSizeReadsMatchStatsAcrossShards(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		c := New(Options[int, int]{Shards: 8, DisableStats: disabled})
		for i := range 50 {
			if err := c.SetWithCost(i, i, int64(i+1)); err != nil {
				t.Fatalf("SetWithCost: %v", err)
			}
		}
		before := c.Stats()
		if got := c.Len(); got != 50 || got != before.Entries {
			t.Fatalf("DisableStats=%v: Len = %d, Stats.Entries = %d; want 50", disabled, got, before.Entries)
		}
		if got := c.Bytes(); got != 1275 || got != before.Bytes {
			t.Fatalf("DisableStats=%v: Bytes = %d, Stats.Bytes = %d; want 1275", disabled, got, before.Bytes)
		}
		if after := c.Stats(); after != before {
			t.Fatalf("DisableStats=%v: reading size changed counters: before %+v, after %+v", disabled, before, after)
		}
		c.Close()
	}
}
