package vss

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// accountsVSS logs each account in with its own token ("tok-<username>"), so a
// test can see WHICH account's token ended up in a URL.
type accountsVSS struct {
	mu     sync.Mutex
	logins map[string]int
}

func newAccountsVSS(t *testing.T) (*accountsVSS, *httptest.Server) {
	t.Helper()
	f := &accountsVSS{logins: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/vss/user/apiLogin.action" {
			writeEnv(w, 10000, "Success", nil)
			return
		}
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["password"] != md5Hex("pw-"+body["username"]) {
			writeEnv(w, 10001, "Account or password error", nil)
			return
		}
		f.mu.Lock()
		f.logins[body["username"]]++
		f.mu.Unlock()
		writeEnv(w, 10000, "Success", map[string]string{"token": "tok-" + body["username"], "pid": "p"})
	}))
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *accountsVSS) loginsOf(user string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.logins[user]
}

func TestVideoURLsUseThePlayerAccount(t *testing.T) {
	f, srv := newAccountsVSS(t)
	c := New(Config{
		BaseURL: srv.URL, Username: "main", Password: "pw-main",
		PlayerUsername: "viewer", PlayerPassword: "pw-viewer",
	})
	ctx := context.Background()
	live, err := c.LiveURL(ctx, "dev1", []int{1}, false)
	if err != nil {
		t.Fatal(err)
	}
	play, err := c.PlaybackURL(ctx, "dev1", []int{1}, time.Now(), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{live, play} {
		if !strings.Contains(u, "token=tok-viewer") || strings.Contains(u, "tok-main") {
			t.Errorf("video URL must carry the player account's token only:\n%s", u)
		}
	}
	// The main account never logged in just to mint a video URL.
	if n := f.loginsOf("main"); n != 0 {
		t.Errorf("main account logged in %d times for video URLs; want 0", n)
	}
	// Calls this service makes for itself still use the main account.
	tok, err := c.Token(ctx)
	if err != nil || tok != "tok-main" {
		t.Fatalf("API token = %q, %v; want tok-main", tok, err)
	}
}

func TestVideoURLsFallBackToMainAccount(t *testing.T) {
	_, srv := newAccountsVSS(t)
	// Only half the player pair: ignored, exactly as before the setting existed.
	c := New(Config{BaseURL: srv.URL, Username: "main", Password: "pw-main", PlayerUsername: "viewer"})
	u, err := c.LiveURL(context.Background(), "dev1", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(u, "token=tok-main") {
		t.Fatalf("without a full player pair the main token is used:\n%s", u)
	}
}

func TestPlayerLoginFailureIsReported(t *testing.T) {
	_, srv := newAccountsVSS(t)
	c := New(Config{
		BaseURL: srv.URL, Username: "main", Password: "pw-main",
		PlayerUsername: "viewer", PlayerPassword: "wrong",
	})
	// A bad player password must fail the URL, not quietly hand out the main
	// account's token instead.
	if u, err := c.LiveURL(context.Background(), "dev1", nil, false); err == nil {
		t.Fatalf("want an error, got URL %s", u)
	}
}

func TestVideoURLsUsePublicURL(t *testing.T) {
	_, srv := newAccountsVSS(t)
	c := New(Config{
		BaseURL: srv.URL, Username: "main", Password: "pw-main",
		PublicURL: "https://vss.example.id/",
	})
	ctx := context.Background()
	live, err := c.LiveURL(ctx, "dev1", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	play, err := c.PlaybackURL(ctx, "dev1", nil, time.Now(), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(live, "https://vss.example.id/vss/apiPage/RealVideo.html?") {
		t.Errorf("live URL not on the public root: %s", live)
	}
	if !strings.HasPrefix(play, "https://vss.example.id/vss/apiPage/ReplayVideo.html?") {
		t.Errorf("playback URL not on the public root: %s", play)
	}
}

func TestVideoURLsDefaultToBaseURL(t *testing.T) {
	_, srv := newAccountsVSS(t)
	c := New(Config{BaseURL: srv.URL, Username: "main", Password: "pw-main"})
	u, err := c.LiveURL(context.Background(), "dev1", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(u, srv.URL+"/vss/apiPage/RealVideo.html?") {
		t.Fatalf("with no PublicURL the page comes from BaseURL: %s", u)
	}
}

func TestPlayerAccountWithoutMainIsNotConfigured(t *testing.T) {
	c := New(Config{PlayerUsername: "viewer", PlayerPassword: "pw-viewer"})
	if _, err := c.LiveURL(context.Background(), "dev1", nil, false); err != ErrNotConfigured {
		t.Fatalf("want ErrNotConfigured, got %v", err)
	}
}
