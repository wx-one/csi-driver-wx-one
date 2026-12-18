/*
Copyright 2017 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package wxone

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"k8s.io/klog/v2"
)

const (
	kib    int64 = 1024
	mib    int64 = kib * 1024
	gib    int64 = mib * 1024
	gib100 int64 = gib * 100
	tib    int64 = gib * 1024
	tib100 int64 = tib * 100

	// storageKind is the special parameter which requests
	// storage of a certain kind (only affects capacity checks).
	storageKind = "kind"

	defaultFsType = "ext4"

	CryptoKeyValue  = "CRYPTO_KEY_VALUE"
	CryptoKeyCipher = "CRYPTO_KEY_CIPHER"
	CryptoKeyHash   = "CRYPTO_KEY_HASH"
	CryptoKeySize   = "CRYPTO_KEY_SIZE"
	CryptoPBKDF     = "CRYPTO_PBKDF"
)

type wxone struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	csi.UnimplementedNodeServer
	csi.UnimplementedGroupControllerServer
	csi.UnimplementedSnapshotMetadataServer
	config  Config
	session *Session

	// gRPC calls involving any of the fields below must be serialized
	// by locking this mutex before starting. Internal helper
	// functions assume that the mutex has been locked.
}

type Config struct {
	DriverName                    string
	Endpoint                      string
	ProxyEndpoint                 string
	NodeID                        string
	VendorVersion                 string
	StateDir                      string
	MaxVolumesPerNode             int64
	MaxVolumeSize                 int64
	AttachLimit                   int64
	Ephemeral                     bool
	ShowVersion                   bool
	EnableAttach                  bool
	EnableTopology                bool
	EnableVolumeExpansion         bool
	EnableControllerModifyVolume  bool
	EnableSnapshotMetadata        bool
	SnapshotMetadataBlockType     csi.BlockMetadataType
	AcceptedMutableParameterNames StringArray
	DisableControllerExpansion    bool
	DisableNodeExpansion          bool
	MaxVolumeExpansionSizeNode    int64
	CheckVolumeLifecycle          bool

	// Mode is what this instance serves: "controller" (one Deployment:
	// create, attach, resize, delete through the WX-ONE API), "node" (the
	// DaemonSet: stage and mount on its node) or "all" (both, for
	// development).
	Mode string
	// ProjectID is the WX-ONE project the volumes live in; empty: from the
	// credentials Secret (projectId) or WX_ONE_PROJECT_ID.
	ProjectID string
	// APIURL is the WX-ONE API (gateway); empty: from the Secret (apiUrl) or
	// WX_ONE_HOST.
	APIURL string
	// CredentialsDir is where the credentials Secret is mounted (username,
	// password, keyId); empty or missing files: the environment.
	CredentialsDir string
	// CredentialsPoll is how often the mounted credentials are checked.
	CredentialsPoll time.Duration
}

const (
	ModeController = "controller"
	ModeNode       = "node"
	ModeAll        = "all"
)

func (c Config) serves(mode string) bool {
	return c.Mode == ModeAll || c.Mode == "" || c.Mode == mode
}

var (
	vendorVersion = "dev"
)

type graphqlClient = graphql.Client

const (
	// Extension with which snapshot files will be saved.
	snapshotExt = ".snap"
)

func NewWXOneDriver(cfg Config) (*wxone, error) {
	if cfg.DriverName == "" {
		return nil, errors.New("no driver name provided")
	}

	switch cfg.Mode {
	case "", ModeAll, ModeController, ModeNode:
	default:
		return nil, fmt.Errorf("unknown mode %q", cfg.Mode)
	}

	if cfg.NodeID == "" && cfg.serves(ModeNode) {
		return nil, errors.New("no node id provided")
	}

	if cfg.Endpoint == "" {
		return nil, errors.New("no driver endpoint provided")
	}

	if err := os.MkdirAll(cfg.StateDir, 0750); err != nil {
		return nil, fmt.Errorf("failed to create dataRoot: %v", err)
	}

	klog.Infof("Driver: %v ", cfg.DriverName)
	klog.Infof("Version: %s", cfg.VendorVersion)

	session := NewSession(CredentialSource{Dir: cfg.CredentialsDir, Host: cfg.APIURL, ProjectID: cfg.ProjectID})
	if cfg.CredentialsPoll > 0 {
		session.PollInterval = cfg.CredentialsPoll
	}
	if r := NewPodReporter(); r != nil {
		session.Reporter = r.Report
	}

	wo := &wxone{
		config:  cfg,
		session: session,
	}
	return wo, nil
}

// api answers the GraphQL client of the shared WX-ONE session and the
// project the driver works in.
func (wo *wxone) api() (gql graphqlClient, projectID string, err error) {
	projectID, err = wo.session.ProjectID()
	if err != nil {
		return nil, "", err
	}
	return wo.session.Client(), projectID, nil
}

func (wo *wxone) Run() error {
	// log in at once and again whenever the mounted key changes; the node
	// plugin never calls the API and has no credentials
	if wo.config.serves(ModeController) {
		go wo.session.Watch(context.Background())
	}

	s := NewNonBlockingGRPCServer()
	var sms csi.SnapshotMetadataServer
	if wo.config.EnableSnapshotMetadata {
		sms = wo
	}
	s.Start(wo.config.Endpoint, wo, wo, wo, wo, sms)
	s.Wait()

	return nil
}

// getVolumePath returns the canonical path for hostpath volume
func (wo *wxone) getVolumePath(volID string) string {
	return filepath.Join(wo.config.StateDir, volID)
}

// getSnapshotPath returns the full path to where the snapshot is stored
func (wo *wxone) getSnapshotPath(snapshotID string) string {
	return filepath.Join(wo.config.StateDir, fmt.Sprintf("%s%s", snapshotID, snapshotExt))
}

func (wo *wxone) getEncryptedDeviceFileName(volID string) string {
	return "wxone-volume-" + volID + "-encrypted"
}

func (wo *wxone) getEncryptedDevicePath(volID string) string {
	return "/dev/mapper/" + wo.getEncryptedDeviceFileName(volID)
}

func (wo *wxone) ensureLuksFormat(devicepath string, passphrase string, cryptoKeyCipher string, cryptoKeyHash string, cryptoKeySize, cryptoPBKDF string) (err error) {
	if err := exec.Command("cryptsetup", "isLuks", devicepath).Run(); err == nil {
		return nil
	}

	cmd := exec.Command("cryptsetup",
		"-q", "luksFormat",
		"--type", "luks2",
		"--cipher", cryptoKeyCipher,
		"--hash", cryptoKeyHash,
		"--key-size", cryptoKeySize,
		"--pbkdf", cryptoPBKDF,
		devicepath, "-d", "/dev/stdin",
	)
	cmd.Stdin = strings.NewReader(passphrase)
	err = cmd.Run()
	if err != nil {
		return err
	}
	return nil
}

func (wo *wxone) isLuksOpen(encryptedVolumePath string) (open bool) {
	cmd := exec.Command("cryptsetup", "status", encryptedVolumePath)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return false
	}
	if strings.Contains(string(output), "inactive") {
		return false
	}
	if strings.Contains(string(output), "is active") {
		return true
	}
	return false
}

func (wo *wxone) ensureLuksOpen(devicepath string, volID string, passphrase string) (encryptedDevicePath string, err error) {
	encryptedVolumePath := wo.getEncryptedDevicePath(volID)

	if !wo.isLuksOpen(encryptedVolumePath) {
		encryptedFileName := wo.getEncryptedDeviceFileName(volID)
		cmd := exec.Command("cryptsetup", "luksOpen", devicepath, encryptedFileName, "-d", "/dev/stdin")
		cmd.Stdin = strings.NewReader(passphrase)
		err = cmd.Run()
		if err != nil {
			return "", err
		}
	}
	return encryptedVolumePath, nil
}

func (wo *wxone) ensureLuksClosed(volID string) (err error) {
	encryptedVolumePath := wo.getEncryptedDevicePath(volID)

	cmd := exec.Command("cryptsetup", "luksClose", encryptedVolumePath)
	if err := cmd.Run(); err != nil {
		return err
	}
	return nil
}

// The parent directory must exist.
func makeFile(pathname string) error {
	f, err := os.OpenFile(pathname, os.O_CREATE, os.FileMode(0644))
	defer f.Close()
	if err != nil {
		if !os.IsExist(err) {
			return err
		}
	}
	return nil
}

func (wo *wxone) ensurePath(path string) (err error) {
	_, err = os.Lstat(path)
	if os.IsNotExist(err) {
		if err = makeFile(path); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	return nil
}

func withDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// isLuks tells whether a device carries a LUKS header.
func isLuks(devicepath string) bool {
	return exec.Command("cryptsetup", "isLuks", devicepath).Run() == nil
}
