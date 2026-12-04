package vss

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// A login refused with 10082 must not be retried for the whole throttle
// window; any other login failure keeps the short cooldown.
func TestLoginCooldownByFailure(t *testing.T) {
	cases := []struct {
		name   string
		status int
		want   time.Duration
	}{
		{"too frequent", statusLoginTooFrequent, loginThrottledCooldown},
		{"wrong password", 10001, loginCooldown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logins atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				logins.Add(1)
				writeEnv(w, tc.status, "refused", nil)
			}))
			t.Cleanup(srv.Close)
			c := New(Config{BaseURL: srv.URL, Username: "u", Password: "p"})

			before := time.Now()
			if _, err := c.Token(context.Background()); err == nil {
				t.Fatal("want a login error")
			}
			for i := 0; i < 5; i++ {
				if _, err := c.Token(context.Background()); err == nil {
					t.Fatal("want the cached login error")
				}
			}
			if n := logins.Load(); n != 1 {
				t.Errorf("%d logins sent; want 1 during the cooldown", n)
			}
			got := c.cooldown.Sub(before)
			if got < tc.want || got > tc.want+5*time.Second {
				t.Errorf("cooldown %v; want %v", got, tc.want)
			}
		})
	}
}
