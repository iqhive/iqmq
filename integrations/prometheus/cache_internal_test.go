package prometheus

import (
	"testing"
	"time"
)

// TestAKeyPastTheLimitDoesNotTakeTheCacheMutex (hunt 11 cx11-12): past the
// limit the overflow value was returned but never stored under the event's
// key, so every event for a folded topic went through admit and took the
// family's mutex, against the cache's doc. A wildcard subscription over more
// topics than MaxSeries, the case the bound exists for, serialised every hook
// call on one lock.
func TestAKeyPastTheLimitDoesNotTakeTheCacheMutex(t *testing.T) {
	c := cache[string, string]{limit: 1}
	build := func(k string) string { return k }
	overflow := func() string { return "other" }
	if got := c.get("t1", build, overflow); got != "t1" {
		t.Fatalf("the first key = %q", got)
	}
	if got := c.get("t2", build, overflow); got != "other" {
		t.Fatalf("a key past the limit = %q, want the overflow", got)
	}
	c.mu.Lock()
	done := make(chan string, 1)
	go func() { done <- c.get("t3", build, overflow) }()
	select {
	case got := <-done:
		c.mu.Unlock()
		if got != "other" {
			t.Fatalf("a key past the limit = %q, want the overflow", got)
		}
	case <-time.After(300 * time.Millisecond):
		c.mu.Unlock()
		<-done
		t.Fatal("a key past the limit blocked on the cache mutex after the family was full")
	}
}
