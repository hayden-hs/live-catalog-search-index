package lab

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestNames(t *testing.T) {
	for _, s := range []string{"Foo", "a,b", "", ".", "test; drop table x", "0foo", "foo.bar", "abcdefghijklmnopqrstuvwxyz000000000000"} {
		if Validate(s) == nil {
			t.Fatalf("accepted invalid name %q", s)
		}
	}
	for _, s := range []string{ID(), "lab_1", "cat_test_run"} {
		if e := Validate(s); e != nil {
			t.Fatal(e)
		}
	}
}

func TestNearestRank(t *testing.T) {
	v := []int64{101, 10, 12, 18}
	orig := slices.Clone(v)
	s := Distribution(v)
	if s["p50_ms"] != 0.012 || s["p95_ms"] != 0.101 || s["observations"] != 4 || !slices.Equal(orig, v) {
		t.Fatal(s)
	}
	if Distribution(nil)["observations"] != 0 {
		t.Fatal("empty set")
	}
}

func TestRunDirectoryPreserved(t *testing.T) {
	d := filepath.Join(t.TempDir(), "a", "b")
	if err := NewOutput(d); err != nil {
		t.Fatal(err)
	}
	if err := NewOutput(d); err == nil {
		t.Fatal("reused directory")
	}
}

func TestUntilCancelled(t *testing.T) {
	c, cancel := context.WithCancel(context.Background())
	cancel()
	if Until(c, time.Now().Add(time.Hour)) != context.Canceled {
		t.Fatal("did not cancel")
	}
}
