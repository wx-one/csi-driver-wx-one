package wxone

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// Credentials are the WX-ONE API key the driver logs in with. Username and
// Password are the key's id and secret (an ordinary WX-ONE API key, in a
// Managed Kubernetes cluster a scoped one the platform makes and rotates).
// KeyID is the key's record id: not secret, reported on the pod so the
// platform sees which key a pod uses.
type Credentials struct {
	Host      string
	Username  string
	Password  string
	KeyID     string
	ProjectID string
}

// Fingerprint identifies a set of credentials without revealing them.
func (c Credentials) Fingerprint() string {
	h := sha256.Sum256([]byte(c.Host + "\x00" + c.Username + "\x00" + c.Password + "\x00" + c.ProjectID))
	return hex.EncodeToString(h[:8])
}

// CredentialSource reads the credentials. In a cluster they come from a
// mounted Secret (Dir) with the files username, password, keyId and
// optionally apiUrl and projectId; kubelet swaps the files on a change, and
// the driver picks them up without a restart. For development the
// environment (WX_ONE_HOST, WX_ONE_USERNAME, WX_ONE_PASSWORD,
// WX_ONE_PROJECT_ID) fills what the directory does not have. Host and
// ProjectID set explicitly (flags) win over both.
type CredentialSource struct {
	Dir       string
	Host      string
	ProjectID string
	Getenv    func(string) string
}

func readTrimmed(dir, name string) (string, error) {
	if dir == "" {
		return "", nil
	}
	b, err := os.ReadFile(filepath.Join(dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func firstNonEmpty(v ...string) string {
	for _, s := range v {
		if s != "" {
			return s
		}
	}
	return ""
}

// Load answers the current credentials, or an error naming what is missing
// (never a value).
func (s CredentialSource) Load() (Credentials, error) {
	getenv := s.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	file := map[string]string{}
	for _, name := range []string{"username", "password", "keyId", "apiUrl", "projectId"} {
		v, err := readTrimmed(s.Dir, name)
		if err != nil {
			return Credentials{}, err
		}
		file[name] = v
	}
	c := Credentials{
		Host:      strings.TrimRight(firstNonEmpty(s.Host, file["apiUrl"], getenv("WX_ONE_HOST")), "/"),
		Username:  firstNonEmpty(file["username"], getenv("WX_ONE_USERNAME")),
		Password:  firstNonEmpty(file["password"], getenv("WX_ONE_PASSWORD")),
		KeyID:     firstNonEmpty(file["keyId"], getenv("WX_ONE_KEY_ID")),
		ProjectID: firstNonEmpty(s.ProjectID, file["projectId"], getenv("WX_ONE_PROJECT_ID")),
	}
	var missing []string
	if c.Host == "" {
		missing = append(missing, "API URL")
	}
	if c.Username == "" {
		missing = append(missing, "username")
	}
	if c.Password == "" {
		missing = append(missing, "password")
	}
	if c.ProjectID == "" {
		missing = append(missing, "project id")
	}
	if len(missing) > 0 {
		return c, errors.New("WX-ONE credentials incomplete: missing " + strings.Join(missing, ", "))
	}
	return c, nil
}
