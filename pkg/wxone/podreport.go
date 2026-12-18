package wxone

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"
)

// KeyIDAnnotation is where a driver pod shows the WX-ONE key it logged in
// with. The platform rotates the key and revokes the old one only once every
// driver pod shows the new one (automation addonCredentials, strategy
// podAnnotation).
const KeyIDAnnotation = "wx.one/credential-key-id"

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// PodReporter writes the key id into the annotation of the driver's own pod
// (POD_NAME, POD_NAMESPACE from the downward API), with the pod's service
// account (RBAC: patch pods in the driver's namespace).
type PodReporter struct {
	Namespace string
	Name      string
	APIServer string
	TokenFile string
	HTTP      *http.Client
}

// NewPodReporter answers a reporter for the pod the driver runs in, or nil
// outside a cluster (development) or without the downward API env.
func NewPodReporter() *PodReporter {
	ns, name := os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME")
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if ns == "" || name == "" || host == "" {
		return nil
	}
	if port == "" {
		port = "443"
	}
	pool := x509.NewCertPool()
	if ca, err := os.ReadFile(serviceAccountDir + "/ca.crt"); err == nil {
		pool.AppendCertsFromPEM(ca)
	}
	return &PodReporter{
		Namespace: ns,
		Name:      name,
		APIServer: "https://" + net.JoinHostPort(host, port),
		TokenFile: serviceAccountDir + "/token",
		HTTP: &http.Client{
			Timeout:   15 * time.Second,
			Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}},
		},
	}
}

// Report sets the annotation to keyID.
func (p *PodReporter) Report(ctx context.Context, keyID string) error {
	token, err := os.ReadFile(p.TokenFile)
	if err != nil {
		return err
	}
	body, _ := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": map[string]string{KeyIDAnnotation: keyID}},
	})
	url := fmt.Sprintf("%s/api/v1/namespaces/%s/pods/%s", p.APIServer, p.Namespace, p.Name)
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/merge-patch+json")
	req.Header.Set("Authorization", "Bearer "+string(bytes.TrimSpace(token)))
	res, err := p.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("patch pod %s/%s: HTTP %d", p.Namespace, p.Name, res.StatusCode)
	}
	return nil
}
