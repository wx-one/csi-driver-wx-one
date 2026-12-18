package wxone

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/vektah/gqlparser/v2/gqlerror"
)

// fakeAPI is the WX-ONE gateway as far as the driver's login goes: the
// challenge/response login of API keys and a GraphQL endpoint that answers
// "me" for a valid session cookie.
type fakeAPI struct {
	mu       sync.Mutex
	keys     map[string]string // username -> password
	sessions map[string]string // cookie -> username
	logins   []string
	gql      int
}

func newFakeAPI(keys map[string]string) (*fakeAPI, *httptest.Server) {
	f := &fakeAPI{keys: keys, sessions: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/challenge", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"salt": "s4lt", "challenge": "ch", "date": "d", "rounds": 3})
	})
	mux.HandleFunc("/login", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		defer f.mu.Unlock()
		pw, ok := f.keys[body["username"]]
		if !ok || body["password"] != loginHash(pw, "s4lt", "ch", "d", 3) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		cookie := "session=" + body["username"] + "-" + string(rune('a'+len(f.logins)))
		f.sessions[cookie] = body["username"]
		f.logins = append(f.logins, body["username"])
		w.Header().Set("Set-Cookie", cookie+"; Path=/; HttpOnly")
	})
	mux.HandleFunc("/graphql", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		user, ok := f.sessions[r.Header.Get("Cookie")]
		f.gql++
		f.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"me": map[string]any{"id": user, "username": user, "role": 6}}})
	})
	return f, httptest.NewServer(mux)
}

// revoke ends a key and its sessions.
func (f *fakeAPI) revoke(username string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.keys, username)
	for c, u := range f.sessions {
		if u == username {
			delete(f.sessions, c)
		}
	}
}

func writeCreds(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	// like kubelet: the new content appears at once
	for name, v := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCredentialSourcePrecedence(t *testing.T) {
	dir := t.TempDir()
	env := map[string]string{"WX_ONE_HOST": "http://env", "WX_ONE_USERNAME": "env-user", "WX_ONE_PASSWORD": "env-pw", "WX_ONE_PROJECT_ID": "env-p"}
	getenv := func(k string) string { return env[k] }

	c, err := CredentialSource{Dir: dir, Getenv: getenv}.Load()
	if err != nil || c.Username != "env-user" || c.Host != "http://env" || c.ProjectID != "env-p" {
		t.Fatalf("env fallback: %+v %v", c, err)
	}

	writeCreds(t, dir, map[string]string{"username": "file-user\n", "password": "file-pw", "keyId": "k1", "apiUrl": "http://file/", "projectId": "file-p"})
	c, err = CredentialSource{Dir: dir, Getenv: getenv}.Load()
	if err != nil || c.Username != "file-user" || c.Password != "file-pw" || c.Host != "http://file" || c.KeyID != "k1" || c.ProjectID != "file-p" {
		t.Fatalf("file: %+v %v", c, err)
	}

	c, _ = CredentialSource{Dir: dir, Host: "http://flag", ProjectID: "flag-p", Getenv: getenv}.Load()
	if c.Host != "http://flag" || c.ProjectID != "flag-p" {
		t.Fatalf("flags: %+v", c)
	}

	_, err = CredentialSource{Dir: t.TempDir(), Getenv: func(string) string { return "" }}.Load()
	if err == nil || !strings.Contains(err.Error(), "missing API URL, username, password, project id") {
		t.Fatalf("missing: %v", err)
	}
}

func TestSessionRotation(t *testing.T) {
	api, srv := newFakeAPI(map[string]string{"key-a": "secret-a"})
	defer srv.Close()
	dir := t.TempDir()
	writeCreds(t, dir, map[string]string{"username": "key-a", "password": "secret-a", "keyId": "id-a", "apiUrl": srv.URL, "projectId": "p"})

	var reported []string
	s := NewSession(CredentialSource{Dir: dir})
	s.Reporter = func(ctx context.Context, keyID string) error {
		reported = append(reported, keyID)
		return nil
	}
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		res, err := me(ctx, s.Client())
		if err != nil || res.Me.Username != "key-a" {
			t.Fatalf("me: %+v %v", res, err)
		}
	}
	if len(api.logins) != 1 {
		t.Fatalf("one login for many calls, got %v", api.logins)
	}

	// the platform writes a new key; the old one still works until revoked
	api.mu.Lock()
	api.keys["key-b"] = "secret-b"
	api.mu.Unlock()
	writeCreds(t, dir, map[string]string{"username": "key-b", "password": "secret-b", "keyId": "id-b"})
	if _, _, err := s.current(ctx); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(api.logins, ","); got != "key-a,key-b" {
		t.Fatalf("logged in again with the new key: %s", got)
	}
	if got := strings.Join(reported, ","); got != "id-a,id-b" {
		t.Fatalf("reported %s", got)
	}

	// now the old key goes: the driver works on with the new one
	api.revoke("key-a")
	res, err := me(ctx, s.Client())
	if err != nil || res.Me.Username != "key-b" {
		t.Fatalf("after revoke: %+v %v", res, err)
	}
}

func TestSessionLogsInAgainWhenTheSessionEnds(t *testing.T) {
	api, srv := newFakeAPI(map[string]string{"key-a": "secret-a"})
	defer srv.Close()
	dir := t.TempDir()
	writeCreds(t, dir, map[string]string{"username": "key-a", "password": "secret-a", "apiUrl": srv.URL, "projectId": "p"})
	s := NewSession(CredentialSource{Dir: dir})
	ctx := context.Background()
	if _, err := me(ctx, s.Client()); err != nil {
		t.Fatal(err)
	}
	// the gateway forgets the session (restart, expiry)
	api.mu.Lock()
	api.sessions = map[string]string{}
	api.mu.Unlock()
	if _, err := me(ctx, s.Client()); err != nil {
		t.Fatalf("retry after 401: %v", err)
	}
	if len(api.logins) != 2 {
		t.Fatalf("logins %v", api.logins)
	}
}

func TestLoginErrorsCarryNoSecret(t *testing.T) {
	_, srv := newFakeAPI(map[string]string{"key-a": "right"})
	defer srv.Close()
	s := NewSession(CredentialSource{})
	_, err := s.login(context.Background(), Credentials{Host: srv.URL, Username: "key-a", Password: "wrong-secret-value"})
	if err == nil || strings.Contains(err.Error(), "wrong-secret-value") {
		t.Fatalf("login error %v", err)
	}
}

func TestHelpers(t *testing.T) {
	if got := freeDevice([]string{"vdb", "/dev/vdc", "vde"}); got != "vdd" {
		t.Fatalf("freeDevice %s", got)
	}
	if got := freeDevice(nil); got != "vdb" {
		t.Fatalf("freeDevice empty %s", got)
	}
	all := append([]string{}, deviceNames...)
	if got := freeDevice(all); got != "" {
		t.Fatalf("freeDevice full %s", got)
	}
	for in, want := range map[int64]int{0: 1, 1: 1, gib: 1, gib + 1: 2, 10 * gib: 10} {
		if got := gibCeil(in); got != want {
			t.Fatalf("gibCeil(%d) = %d, want %d", in, got, want)
		}
	}
	serial, err := diskSerial("3f2504e0-4f89-41d3-9a0c-0305e82c3301")
	if err != nil || serial != "PyUE4PiR05oMAwXoLDMB" {
		t.Fatalf("diskSerial %s %v", serial, err)
	}
	if _, err := diskSerial("not-a-uuid"); err == nil {
		t.Fatal("diskSerial accepted garbage")
	}
	nf := gqlerror.List{{Message: "Volume not found", Extensions: map[string]any{"code": "NOT_FOUND"}}}
	if !isNotFound(nf) || isNotFound(errors.New("timeout")) || isNotFound(nil) {
		t.Fatal("isNotFound")
	}
}
