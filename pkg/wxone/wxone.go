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
	"path"
	"path/filepath"
	"sync"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	utilexec "k8s.io/utils/exec"

	"github.com/wx-one/csi-driver-wx-one/pkg/state"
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
	mutex sync.Mutex
	state state.State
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
	Capacity                      Capacity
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

	s, err := state.New(path.Join(cfg.StateDir, "state.json"))
	if err != nil {
		return nil, err
	}
	wo := &wxone{
		config: cfg,
		state:  s,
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

// createVolume creates a volume using the wx one client
//
// It returns the wx one volume.
func (wo *wxone) createVolume(name string, cap int64, volAccessType state.AccessType, ephemeral bool, kind string) (*createVolumeCreateVolumeW1VolumeResponseMsgW1Volume, error) {
	// TODO: Check for available capacity quota using cap
	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	capacityGigabytes := int(float64(cap) / (1024 * 1024 * 1024))
	volume, err := createVolume(wxOneClients.ctx, wxOneClients.graphqlClient, name, project.GetDefaultProject.Msg.Id, capacityGigabytes, "ssd")
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error creating wx one volume %v", err))
	}

	return &volume.CreateVolume.Msg, nil
}

func (wo *wxone) getVolumeByName(name string) (*getVolumeGetVolumeW1VolumeResponseMsgW1Volume, error) {
	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	volume, err := getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, "", name, project.GetDefaultProject.Msg.Id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one volume %v", err))
	}
	return &volume.GetVolume.Msg, nil
}

func (wo *wxone) getVolumeByID(id string) (*getVolumeGetVolumeW1VolumeResponseMsgW1Volume, error) {
	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	volume, err := getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, id, "", project.GetDefaultProject.Msg.Id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one volume %v", err))
	}
	return &volume.GetVolume.Msg, nil
}

func (wo *wxone) getInstanceByName(name string) (*getInstanceGetInstanceW1InstanceResponseMsgW1Instance, error) {
	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default project %v", err))
	}

	instance, err := getInstance(wxOneClients.ctx, wxOneClients.graphqlClient, "", name, project.GetDefaultProject.Msg.Id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one instance %v", err))
	}
	return &instance.GetInstance.Msg, nil
}

func (wo *wxone) attachVolumeToInstance(volumeId string, instanceId string) (attachementResponse interface{}, err error) {
	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	_, err = attachVolumeToInstance(wxOneClients.ctx, wxOneClients.graphqlClient, volumeId, project.GetDefaultProject.Msg.Id, instanceId, "")
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one volume %v", err))
	}
	return nil, nil
}

// deleteVolume deletes the wxone volume.
func (wo *wxone) deleteVolume(volID string) error {
	klog.V(4).Infof("starting to delete wxone volume: %s", volID)

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return fmt.Errorf("error initializing wx one clients %v", err)
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return fmt.Errorf("error fetching wx one default proejct %v", err)
	}

	wxOneVolume, err := getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, volID, "", project.GetDefaultProject.Msg.Id)
	if err != nil {
		return fmt.Errorf("error deleting wx one volume %v", err)
	}

	_, err = deleteVolume(wxOneClients.ctx, wxOneClients.graphqlClient, wxOneVolume.GetVolume.Msg.Id, project.GetDefaultProject.Msg.Id)
	if err != nil {
		return fmt.Errorf("error deleting wx one volume %v", err)
	}

	klog.V(4).Infof("deleted wxone volume: %s = %+v", volID)
	return nil
}

func (wo *wxone) sumVolumeSizes(kind string) (sum int64) {
	for _, volume := range wo.state.GetVolumes() {
		if volume.Kind == kind {
			sum += volume.VolSize
		}
	}
	return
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

// loadFromSnapshot populates the given destPath with data from the snapshotID
func (wo *wxone) loadFromSnapshot(size int64, snapshotId, destPath string, mode state.AccessType) error {
	snapshot, err := wo.state.GetSnapshotByID(snapshotId)
	if err != nil {
		return err
	}
	if !snapshot.ReadyToUse {
		return fmt.Errorf("snapshot %v is not yet ready to use", snapshotId)
	}
	if snapshot.SizeBytes > size {
		return status.Errorf(codes.InvalidArgument, "snapshot %v size %v is greater than requested volume size %v", snapshotId, snapshot.SizeBytes, size)
	}
	snapshotPath := snapshot.Path

	var cmd []string
	switch mode {
	case state.MountAccess:
		cmd = []string{"tar", "zxvf", snapshotPath, "-C", destPath}
	case state.BlockAccess:
		cmd = []string{"dd", "if=" + snapshotPath, "of=" + destPath}
	default:
		return status.Errorf(codes.InvalidArgument, "unknown accessType: %d", mode)
	}

	executor := utilexec.New()
	klog.V(4).Infof("Command Start: %v", cmd)
	out, err := executor.Command(cmd[0], cmd[1:]...).CombinedOutput()
	klog.V(4).Infof("Command Finish: %v", string(out))
	if err != nil {
		return fmt.Errorf("failed pre-populate data from snapshot %v: %w: %s", snapshotId, err, out)
	}
	return nil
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

// loadFromVolume populates the given destPath with data from the srcVolumeID
func (wo *wxone) loadFromVolume(size int64, srcVolumeId, destPath string, mode state.AccessType) error {
	hostPathVolume, err := wo.state.GetVolumeByID(srcVolumeId)
	if err != nil {
		return err
	}
	if hostPathVolume.VolSize > size {
		return status.Errorf(codes.InvalidArgument, "volume %v size %v is greater than requested volume size %v", srcVolumeId, hostPathVolume.VolSize, size)
	}
	if mode != hostPathVolume.VolAccessType {
		return status.Errorf(codes.InvalidArgument, "volume %v mode is not compatible with requested mode", srcVolumeId)
	}

	switch mode {
	case state.MountAccess:
		return loadFromFilesystemVolume(hostPathVolume, destPath)
	case state.BlockAccess:
		return loadFromBlockVolume(hostPathVolume, destPath)
	default:
		return status.Errorf(codes.InvalidArgument, "unknown accessType: %d", mode)
	}
}

func loadFromFilesystemVolume(hostPathVolume state.Volume, destPath string) error {
	srcPath := hostPathVolume.VolPath
	isEmpty, err := hostPathIsEmpty(srcPath)
	if err != nil {
		return fmt.Errorf("failed verification check of source wxone volume %v: %w", hostPathVolume.VolID, err)
	}

	// If the source wxone volume is empty it's a noop and we just move along, otherwise the cp call will fail with a a file stat error DNE
	if !isEmpty {
		args := []string{"-a", srcPath + "/.", destPath + "/"}
		executor := utilexec.New()
		out, err := executor.Command("cp", args...).CombinedOutput()
		if err != nil {
			return fmt.Errorf("failed pre-populate data from volume %v: %s: %w", hostPathVolume.VolID, out, err)
		}
	}
	return nil
}

func loadFromBlockVolume(hostPathVolume state.Volume, destPath string) error {
	srcPath := hostPathVolume.VolPath
	args := []string{"if=" + srcPath, "of=" + destPath}
	executor := utilexec.New()
	out, err := executor.Command("dd", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("failed pre-populate data from volume %v: %w: %s", hostPathVolume.VolID, err, out)
	}
	return nil
}

func (wo *wxone) getAttachCount() int64 {
	count := int64(0)
	for _, vol := range wo.state.GetVolumes() {
		if vol.Attached {
			count++
		}
	}
	return count
}

func (wo *wxone) createSnapshotFromVolume(vol state.Volume, file string, opts ...string) error {
	var args []string
	var cmdName string
	if vol.VolAccessType == state.BlockAccess {
		klog.V(4).Infof("Creating snapshot of Raw Block Mode Volume")
		cmdName = "cp"
		args = []string{vol.VolPath, file}
	} else {
		klog.V(4).Infof("Creating snapshot of Filesystem Mode Volume")
		cmdName = "tar"
		opts = append(
			[]string{"czf", file, "-C", vol.VolPath},
			opts...,
		)
		args = []string{"."}
	}
	executor := utilexec.New()
	optsAndArgs := append(opts, args...)
	out, err := executor.Command(cmdName, optsAndArgs...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("failed create snapshot: %w: %s", err, out)
	}

	return nil
}
