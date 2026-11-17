package status

import (
	"testing"
	"time"
)

func TestCacheAge(t *testing.T) {
	var c Cache
	if _, ok := c.Last(); ok {
		t.Fatal("empty cache has Last")
	}
	if c.State() != "" {
		t.Fatalf("empty State = %q", c.State())
	}
	t0 := time.Unix(1000, 0)
	payload := []byte("<Idle|MPos:0,0,0>\n")
	c.Set(payload, t0)
	if got, ok := c.Get(t0.Add(time.Second), 1500*time.Millisecond); !ok || string(got) != string(payload) {
		t.Fatalf("fresh Get = (%q, %v)", got, ok)
	}
	if _, ok := c.Get(t0.Add(2*time.Second), 1500*time.Millisecond); ok {
		t.Fatal("stale Get ok")
	}
	if got, ok := c.Last(); !ok || string(got) != string(payload) {
		t.Fatalf("Last = (%q, %v)", got, ok)
	}
	if c.State() != "Idle" {
		t.Fatalf("State = %q", c.State())
	}
}

func TestCacheCopiesPayload(t *testing.T) {
	var c Cache
	b := []byte("<Run|MPos:0>\n")
	c.Set(b, time.Unix(1, 0))
	b[1] = 'X'
	if c.State() != "Run" {
		t.Fatalf("State = %q after caller mutated its slice", c.State())
	}
}
