package kv

import "testing"

func apply(t *testing.T, s *Store, c Command) {
	t.Helper()
	data, err := Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Apply(data)
	if err != nil {
		t.Fatal(err)
	}
	if got != c {
		t.Fatalf("Apply returned %+v, want %+v", got, c)
	}
}

func TestPutAndDelete(t *testing.T) {
	s := New()
	apply(t, s, Command{ID: "1", Op: Put, Key: "a", Value: "x"})
	apply(t, s, Command{ID: "2", Op: Put, Key: "a", Value: "y"})
	if v, ok := s.Get("a"); !ok || v != "y" {
		t.Fatalf("Get = %q, %v", v, ok)
	}
	apply(t, s, Command{ID: "3", Op: Delete, Key: "a"})
	if _, ok := s.Get("a"); ok {
		t.Fatal("key still there after delete")
	}
}

func TestIgnoresNoOp(t *testing.T) {
	if _, err := New().Apply(nil); err != nil {
		t.Fatal(err)
	}
}

func TestRejectsBadData(t *testing.T) {
	s := New()
	for _, data := range []string{"not json", `{"Op":"explode","Key":"a"}`} {
		if _, err := s.Apply([]byte(data)); err == nil {
			t.Errorf("%q: expected an error", data)
		}
	}
}

func TestConcurrentUse(t *testing.T) {
	s := New()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			s.Get("a")
		}
	}()
	for range 100 {
		apply(t, s, Command{Op: Put, Key: "a", Value: "x"})
	}
	<-done
}

func TestSnapshotRestore(t *testing.T) {
	from := New()
	apply(t, from, Command{Op: Put, Key: "a", Value: "x"})
	data, err := from.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	to := New()
	apply(t, to, Command{Op: Put, Key: "stale", Value: "y"})
	if err := to.Restore(data); err != nil {
		t.Fatal(err)
	}
	if v, _ := to.Get("a"); v != "x" {
		t.Fatalf("a = %q", v)
	}
	if _, ok := to.Get("stale"); ok {
		t.Fatal("Restore kept an old key")
	}
}
