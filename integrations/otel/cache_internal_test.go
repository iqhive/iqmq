package otel

import (
	"testing"
	"time"
)

// TestAKeyPastTheLimitDoesNotTakeTheCacheMutex (hunt 11 cx11-12): past the
// limit an event's own key was never stored, so every span for a folded topic
// went through admit and took the one mutex, against the cache's doc. A
// wildcard subscription over more topics than MaxSeries serialised every span
// start on one lock.
func TestAKeyPastTheLimitDoesNotTakeTheCacheMutex(t *testing.T) {
	c := cache[string, string]{limit: 1}
	build := func(k string) string { return "built " + k }
	fold := func(string) string { return "other" }
	if got := c.get("t1", build, fold); got != "built t1" {
		t.Fatalf("the first key = %q", got)
	}
	if got := c.get("t2", build, fold); got != "built other" {
		t.Fatalf("a key past the limit = %q, want the folded key's", got)
	}
	c.mu.Lock()
	done := make(chan string, 1)
	go func() { done <- c.get("t3", build, fold) }()
	select {
	case got := <-done:
		c.mu.Unlock()
		if got != "built other" {
			t.Fatalf("a key past the limit = %q, want the folded key's", got)
		}
	case <-time.After(300 * time.Millisecond):
		c.mu.Unlock()
		<-done
		t.Fatal("a key past the limit blocked on the cache mutex after the folded key was admitted")
	}
}
