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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/volume/util/volumepathhandler"
	utilexec "k8s.io/utils/exec"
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
	config Config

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
}

var (
	vendorVersion = "dev"
)

const (
	// Extension with which snapshot files will be saved.
	snapshotExt = ".snap"
)

func NewWXOneDriver(cfg Config) (*wxone, error) {
	if cfg.DriverName == "" {
		return nil, errors.New("no driver name provided")
	}

	if cfg.NodeID == "" {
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

	wo := &wxone{
		config: cfg,
	}
	return wo, nil
}

func (wo *wxone) Run() error {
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

// hostPathIsEmpty is a simple check to determine if the specified wxone directory
// is empty or not.
func hostPathIsEmpty(p string) (bool, error) {
	f, err := os.Open(p)
	if err != nil {
		return true, fmt.Errorf("unable to open wxone volume, error: %v", err)
	}
	defer f.Close()

	_, err = f.Readdir(1)
	if err == io.EOF {
		return true, nil
	}
	return false, err
}

func (wo *wxone) loadVolume(name string) (vol *getVolumeGetVolumeW1VolumeResponseMsgW1Volume, err error) {
	klog.V(4).Infof("starting to load wxone volume: %s", name)

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, fmt.Errorf("error initializing wx one clients %v", err)
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, fmt.Errorf("error loading wx one default project %v", err)
	}

	volume, err := getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, "", name, project.GetDefaultProject.Msg.Id)
	if err != nil {
		return nil, fmt.Errorf("error getting wx one volume %v", err)
	}

	return &volume.GetVolume.Msg, nil
}

// TODO: START remove this once tested against real infrastructure. The device path needs to be determined than
func (wo *wxone) ensureFakeLoopDevice(vol *getVolumeResponse) (loopDevice string, err error) {
	path := wo.getVolumePath(vol.GetVolume.Msg.Id)
	executor := utilexec.New()
	size := fmt.Sprintf("%dG", vol.GetVolume.Msg.Size)
	// Create a block file if not already exist.
	_, err = os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			out, err := executor.Command("fallocate", "-l", size, path).CombinedOutput()
			if err != nil {
				return "", fmt.Errorf("failed to create block device: %v, %v", err, string(out))
			}
		} else {
			return "", fmt.Errorf("failed to stat block device: %v, %v", path, err)
		}
	}
	volPathHandler := volumepathhandler.VolumePathHandler{}

	// Create a loop device not already exist.
	loopDevice, err = volPathHandler.GetLoopDevice(path)
	if err != nil {
		_, err = volPathHandler.AttachFileDevice(path)
		if err != nil {
			// Remove the block file because it'll no longer be used again.
			if err2 := os.Remove(path); err2 != nil {
				klog.Errorf("failed to cleanup block file %s: %v", path, err2)
			}
			return "", fmt.Errorf("failed to attach device %v: %v", path, err)
		}
	}

	// Get loop device from the volume path.
	loopDevice, err = volPathHandler.GetLoopDevice(path)
	if err != nil {
		return "", fmt.Errorf("failed to get the loop device: %w", err)
	}

	return loopDevice, nil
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

	if !wo.isLuksOpen(encryptedDevicePath) {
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
