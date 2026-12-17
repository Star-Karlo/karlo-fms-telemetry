package caller

import (
	"context"
	"testing"
)

func TestActor(t *testing.T) {
	for _, c := range []struct{ key, typed, want string }{
		{"developer", "budi", "developer:budi"},
		{"fms", "fms:user:42", "fms:user:42"},
		{"developer", "fms:user:42", "developer:fms:user:42"}, // cannot pass as FMS
		{"developer", "developers:x", "developer:developers:x"},
		{"", "budi", "budi"},
	} {
		if got := Actor(With(context.Background(), c.key), c.typed); got != c.want {
			t.Errorf("key %q, typed %q: got %q, want %q", c.key, c.typed, got, c.want)
		}
	}
	if got := Actor(context.Background(), "budi"); got != "budi" {
		t.Errorf("no key noted: got %q", got)
	}
}
