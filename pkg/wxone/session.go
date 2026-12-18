package wxone

import (
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Khan/genqlient/graphql"
	"k8s.io/klog/v2"
)

// Session is the driver's one login at the WX-ONE API, shared by every gRPC
// call. It logs in with the current credentials when it has no session yet,
// when the credentials changed (a rotation: the platform writes a new key
// into the mounted Secret) and when the API answers that the session is not
// valid any more (once per request). A successful login with a new key is
// reported (Reporter), so the platform knows when it may revoke the old one.
type Session struct {
	Source       CredentialSource
	HTTP         *http.Client
	Reporter     func(ctx context.Context, keyID string) error
	PollInterval time.Duration

	mu          sync.Mutex
	cookie      string
	fingerprint string
	creds       Credentials
	reported    string
}

// NewSession makes a session over src; nothing is done until it is used.
func NewSession(src CredentialSource) *Session {
	return &Session{
		Source:       src,
		HTTP:         &http.Client{Timeout: 30 * time.Second},
		PollInterval: 10 * time.Second,
	}
}

// ProjectID is the project the driver works in (from the credentials'
// source), loaded fresh.
func (s *Session) ProjectID() (string, error) {
	c, err := s.Source.Load()
	if err != nil {
		return "", err
	}
	return c.ProjectID, nil
}

// Client is a GraphQL client that logs in as needed.
func (s *Session) Client() graphql.Client {
	return sessionClient{s: s}
}

// current answers a valid cookie, logging in first when there is none or the
// credentials changed.
func (s *Session) current(ctx context.Context) (string, Credentials, error) {
	c, err := s.Source.Load()
	if err != nil {
		return "", c, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cookie != "" && s.fingerprint == c.Fingerprint() {
		return s.cookie, s.creds, nil
	}
	cookie, err := s.login(ctx, c)
	if err != nil {
		return "", c, err
	}
	if s.fingerprint != "" && s.fingerprint != c.Fingerprint() {
		klog.Infof("WX-ONE credentials changed, logged in with key %s", c.KeyID)
	}
	s.cookie, s.fingerprint, s.creds = cookie, c.Fingerprint(), c
	if s.Reporter != nil && c.KeyID != "" && c.KeyID != s.reported {
		if err := s.Reporter(ctx, c.KeyID); err != nil {
			klog.Warningf("could not report the key in use: %v", err)
		} else {
			s.reported = c.KeyID
		}
	}
	return cookie, c, nil
}

// invalidate drops the session if it is still the one that failed.
func (s *Session) invalidate(cookie string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cookie == cookie {
		s.cookie = ""
	}
}

// Watch logs in again as soon as the credentials change, also while no
// volume is being worked on, so the new key is in use (and reported) before
// the platform revokes the old one. Returns when ctx ends.
func (s *Session) Watch(ctx context.Context) {
	t := time.NewTicker(s.PollInterval)
	defer t.Stop()
	for {
		if _, _, err := s.current(ctx); err != nil {
			klog.Warningf("WX-ONE login: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// authFailure tells whether an API error means the session is not valid.
func authFailure(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *graphql.HTTPError
	if errors.As(err, &httpErr) && (httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "Must be logged in") || strings.Contains(msg, "SESSION_")
}

type sessionClient struct{ s *Session }

func (sc sessionClient) MakeRequest(ctx context.Context, req *graphql.Request, resp *graphql.Response) error {
	for attempt := 0; ; attempt++ {
		cookie, c, err := sc.s.current(ctx)
		if err != nil {
			return err
		}
		httpClient := &http.Client{
			Timeout: sc.s.HTTP.Timeout,
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				r.Header.Set("Cookie", cookie)
				t := sc.s.HTTP.Transport
				if t == nil {
					t = http.DefaultTransport
				}
				return t.RoundTrip(r)
			}),
		}
		err = graphql.NewClient(c.Host+"/graphql", httpClient).MakeRequest(ctx, req, resp)
		if attempt == 0 && authFailure(err) {
			sc.s.invalidate(cookie)
			continue
		}
		return err
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func (s *Session) postJSON(ctx context.Context, url string, body any) (*http.Response, []byte, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, nil, err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	res, err := s.HTTP.Do(r)
	if err != nil {
		return nil, nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	return res, data, err
}

// loginHash answers what the API expects as password for a challenge (the
// WX-ONE challenge/response login, the same the console and the terraform
// provider use).
func loginHash(password, salt, challenge, date string, rounds int) string {
	hash := sha512.Sum512([]byte(strings.ToUpper(password) + salt))
	hash = sha512.Sum512([]byte(challenge + date + "wizardtales.com" + hex.EncodeToString(hash[:])))
	for i := 1; i < rounds; i++ {
		hash = sha512.Sum512([]byte(challenge + date + "wizardtales.com" + hex.EncodeToString(hash[:])))
	}
	return hex.EncodeToString(hash[:])
}

// login answers the session cookie for c. Errors never carry the secret.
func (s *Session) login(ctx context.Context, c Credentials) (string, error) {
	res, body, err := s.postJSON(ctx, c.Host+"/challenge", map[string]string{"username": c.Username})
	if err != nil {
		return "", fmt.Errorf("challenge: %w", err)
	}
	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("challenge: HTTP %d", res.StatusCode)
	}
	var ch struct {
		Salt      string  `json:"salt"`
		Challenge string  `json:"challenge"`
		Date      string  `json:"date"`
		Rounds    float64 `json:"rounds"`
	}
	if err := json.Unmarshal(body, &ch); err != nil || ch.Challenge == "" {
		return "", fmt.Errorf("challenge: unexpected answer")
	}
	res, _, err = s.postJSON(ctx, c.Host+"/login", map[string]string{
		"username": c.Username,
		"password": loginHash(c.Password, ch.Salt, ch.Challenge, ch.Date, int(ch.Rounds)),
	})
	if err != nil {
		return "", fmt.Errorf("login: %w", err)
	}
	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("login: HTTP %d", res.StatusCode)
	}
	cookie := strings.Split(res.Header.Get("Set-Cookie"), ";")[0]
	if cookie == "" {
		return "", fmt.Errorf("login: no session cookie")
	}
	return cookie, nil
}
