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
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/net/context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
)

const (
	deviceID = "deviceID"
)

var deviceNames = []string{
	"vdb",
	"vdc",
	"vdd",
	"vde",
	"vdf",
	"vdg",
	"vdh",
	"vdi",
	"vdj",
	"vdk",
	"vdl",
	"vdm",
	"vdn",
	"vdo",
	"vdp",
	"vdq",
	"vdr",
	"vds",
	"vdt",
	"vdu",
	"vdv",
	"vdw",
	"vdx",
	"vdy",
	"vdz",
}

func (wo *wxone) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (resp *csi.CreateVolumeResponse, finalErr error) {
	if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME); err != nil {
		klog.V(3).Infof("invalid create volume req: %v", req)
		return nil, err
	}

	if len(req.GetMutableParameters()) > 0 {
		if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_MODIFY_VOLUME); err != nil {
			klog.V(3).Infof("invalid create volume req: %v", req)
			return nil, err
		}
		// Check if the mutable parameters are in the accepted list
		if err := wo.validateVolumeMutableParameters(req.MutableParameters); err != nil {
			return nil, err
		}
	}

	// Check arguments
	if len(req.GetName()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Name missing in request")
	}
	caps := req.GetVolumeCapabilities()
	if caps == nil {
		return nil, status.Error(codes.InvalidArgument, "Volume Capabilities missing in request")
	}

	// Keep a record of the requested access types.
	var accessTypeMount bool

	for _, cap := range caps {
		if cap.GetBlock() != nil {
			return nil, status.Error(codes.InvalidArgument, "Block access type is not supported")
		}
		if cap.GetMount() != nil {
			accessTypeMount = true
		}
	}
	// A real driver would also need to check that the other
	// fields in VolumeCapabilities are sane. The check above is
	// just enough to pass the "[Testpattern: Dynamic PV (block
	// volmode)] volumeMode should fail in binding dynamic
	// provisioned PV to PVC" storage E2E test.

	if !accessTypeMount {
		return nil, status.Error(codes.InvalidArgument, "access type mount must be specified")
	}

	capacity := int64(req.GetCapacityRange().GetRequiredBytes())
	topologies := []*csi.Topology{}
	if wo.config.EnableTopology {
		topologies = append(topologies, &csi.Topology{Segments: map[string]string{TopologyKeyNode: wo.config.NodeID}})
	}

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	// Need to check for already existing volume name, and if found
	// check for the requested capacity and already allocated capacity
	exVol, err := getVolume(ctx, gql, "", req.GetName(), projectID)
	if err != nil && !isNotFound(err) {
		// not knowing whether it exists must not make a second one
		return nil, apiError(err, "volume %s", req.GetName())
	}
	if err == nil && exVol.GetVolume.Msg.Id != "" {
		// Since err is nil, it means the volume with the same name already exists
		// need to check if the size of existing volume is the same as in new
		// request

		existingVolumeSize := int64(exVol.GetVolume.Msg.Size) * gib

		if exVol.GetVolume.Msg.Size != gibCeil(capacity) {
			return nil, status.Errorf(codes.AlreadyExists, "Volume with the same name: %s but with different size already exist", req.GetName())
		}
		if req.GetVolumeContentSource() != nil {
			return nil, status.Error(codes.InvalidArgument, "cloning from a snapshot or another volume is currently not supported")
		}
		return &csi.CreateVolumeResponse{
			Volume: &csi.Volume{
				VolumeId:           exVol.GetVolume.Msg.Id,
				CapacityBytes:      existingVolumeSize,
				VolumeContext:      req.GetParameters(),
				ContentSource:      req.GetVolumeContentSource(),
				AccessibleTopology: topologies,
			},
		}, nil
	}

	kind := req.GetParameters()[storageKind]
	if kind == "" {
		kind = "ssd"
	}
	// WX-ONE volumes come in whole GiB: at least what was asked for
	capacityGigabytes := gibCeil(capacity)
	if limit := req.GetCapacityRange().GetLimitBytes(); limit > 0 && int64(capacityGigabytes)*gib > limit {
		return nil, status.Errorf(codes.OutOfRange, "no whole GiB size between %d and %d bytes", capacity, limit)
	}
	vol, err := createVolume(ctx, gql, req.GetName(), projectID, capacityGigabytes, W1VolumeType(kind))
	if err != nil {
		return nil, apiError(err, "create volume %s", req.GetName())
	}
	klog.V(4).Infof("created wx one volume %s", vol.CreateVolume.Msg.Id)

	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:           vol.CreateVolume.Msg.Id,
			CapacityBytes:      int64(capacityGigabytes) * gib,
			VolumeContext:      req.GetParameters(),
			ContentSource:      req.GetVolumeContentSource(),
			AccessibleTopology: topologies,
		},
	}, nil
}

func (wo *wxone) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	// Check arguments
	if len(req.GetVolumeId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}

	if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME); err != nil {
		klog.V(3).Infof("invalid delete volume req: %v", req)
		return nil, err
	}

	volId := req.GetVolumeId()

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	_, err = getVolume(ctx, gql, volId, "", projectID)
	if isNotFound(err) {
		// already deleted
		return &csi.DeleteVolumeResponse{}, nil
	}
	if err != nil {
		return nil, apiError(err, "volume %s", volId)
	}

	if _, err := deleteVolume(ctx, gql, volId, projectID); err != nil {
		return nil, fmt.Errorf("failed to delete volume %v: %w", volId, err)
	}
	klog.V(4).Infof("volume %v successfully deleted", volId)

	return &csi.DeleteVolumeResponse{}, nil
}

func (wo *wxone) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	return &csi.ControllerGetCapabilitiesResponse{
		Capabilities: wo.getControllerServiceCapabilities(),
	}, nil
}

func (wo *wxone) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {

	// Check arguments
	if len(req.GetVolumeId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID cannot be empty")
	}
	if len(req.VolumeCapabilities) == 0 {
		return nil, status.Error(codes.InvalidArgument, req.VolumeId)
	}

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	if _, err = getVolume(ctx, gql, req.GetVolumeId(), "", projectID); err != nil {
		return nil, err
	}

	for _, cap := range req.GetVolumeCapabilities() {
		// TODO check capabilities
		if cap.GetMount() == nil && cap.GetBlock() == nil {
			return nil, status.Error(codes.InvalidArgument, "cannot have both mount and block access type be undefined")
		}
	}

	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeContext:      req.GetVolumeContext(),
			VolumeCapabilities: req.GetVolumeCapabilities(),
			Parameters:         req.GetParameters(),
		},
	}, nil
}

func (wo *wxone) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	if !wo.config.EnableAttach {
		return nil, status.Error(codes.Unimplemented, "ControllerPublishVolume is not supported")
	}

	if len(req.VolumeId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID cannot be empty")
	}
	if len(req.NodeId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Node ID cannot be empty")
	}
	if req.VolumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "Volume Capabilities cannot be empty")
	}

	// in the development mode one instance per node serves both sides
	if wo.config.Mode == ModeAll && req.NodeId != wo.config.NodeID {
		return nil, status.Errorf(codes.NotFound, "Not matching Node ID %s to wxone Node ID %s", req.NodeId, wo.config.NodeID)
	}

	klog.V(3).Infof("Request to attach Volume %s to NodeId %s", req.VolumeId, req.NodeId)

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	vol, err := getVolume(ctx, gql, req.VolumeId, "", projectID)
	if err != nil {
		return nil, apiError(err, "volume %s", req.VolumeId)
	}

	// the node's VM: the Kubernetes node name is the VM's name
	instance, err := getInstance(ctx, gql, "", req.NodeId, projectID)
	if err != nil {
		return nil, apiError(err, "node VM %s", req.NodeId)
	}
	instanceID := instance.GetInstance.Msg.Id
	if instanceID == "" {
		return nil, status.Errorf(codes.NotFound, "node VM %s not found", req.NodeId)
	}

	attachment, err := getVolumeAttachment(ctx, gql, req.VolumeId, projectID)
	if err != nil {
		return nil, apiError(err, "attachment of volume %s", req.VolumeId)
	}
	switch attachment.GetVolumeAttachment.Msg.Id {
	case instanceID:
		// already attached here: idempotent
		return &csi.ControllerPublishVolumeResponse{PublishContext: map[string]string{}}, nil
	case "":
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s is attached to another VM", req.VolumeId)
	}

	used := make([]string, 0, len(instance.GetInstance.Msg.Volumes))
	for _, v := range instance.GetInstance.Msg.Volumes {
		used = append(used, v.Device)
	}
	device := freeDevice(used)
	if device == "" {
		return nil, status.Errorf(codes.ResourceExhausted, "node VM %s has no free device name", req.NodeId)
	}
	klog.V(3).Infof("Using devicename %s", device)

	_, err = attachVolumeToInstance(ctx, gql, vol.GetVolume.Msg.Id, projectID, instanceID, device)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "Error attaching volume %s to node %s: %v", req.VolumeId, req.NodeId, err.Error())
	}

	klog.V(3).Infof("Volume %s attached successfull to NodeId %s", req.VolumeId, req.NodeId)

	return &csi.ControllerPublishVolumeResponse{
		PublishContext: map[string]string{},
	}, nil
}

// freeDevice answers the first device name of deviceNames not in used
// (names as /dev/<name> or bare), "" when all are taken.
func freeDevice(used []string) string {
	taken := map[string]bool{}
	for _, d := range used {
		taken[strings.TrimPrefix(d, "/dev/")] = true
	}
	for _, d := range deviceNames {
		if !taken[d] {
			return d
		}
	}
	return ""
}

func (wo *wxone) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	if !wo.config.EnableAttach {
		return nil, status.Error(codes.Unimplemented, "ControllerUnpublishVolume is not supported")
	}

	if len(req.VolumeId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID cannot be empty")
	}

	// Empty node id is not a failure as per Spec
	if wo.config.Mode == ModeAll && req.NodeId != "" && req.NodeId != wo.config.NodeID {
		return nil, status.Errorf(codes.NotFound, "Node ID %s does not match to expected Node ID %s", req.NodeId, wo.config.NodeID)
	}

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	attachment, err := getVolumeAttachment(ctx, gql, req.VolumeId, projectID)
	if isNotFound(err) {
		// Not an error: a non-existent volume is not published.
		// See also https://github.com/kubernetes-csi/external-attacher/pull/165
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	if err != nil {
		return nil, apiError(err, "attachment of volume %s", req.VolumeId)
	}
	instanceID := attachment.GetVolumeAttachment.Msg.Id
	if instanceID == "" {
		// detached already
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	if req.NodeId != "" {
		instance, err := getInstance(ctx, gql, "", req.NodeId, projectID)
		if err == nil && instance.GetInstance.Msg.Id != "" && instance.GetInstance.Msg.Id != instanceID {
			// attached to another VM, not to the node asked about
			return &csi.ControllerUnpublishVolumeResponse{}, nil
		}
	}
	_, err = detachVolumeFromInstance(ctx, gql, req.VolumeId, projectID, instanceID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error detaching wx one volume from instance %v", err)
	}

	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

func (wo *wxone) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	maxVolumeSize := wo.config.MaxVolumeSize

	kind := req.GetParameters()[storageKind]

	klog.V(3).Infof("Capacity requested for kind %s", kind)

	// TODO get resource quota of available storage
	return &csi.GetCapacityResponse{
		AvailableCapacity: 1024 * 1024 * 1024 * 1024,
		MaximumVolumeSize: &wrapperspb.Int64Value{Value: maxVolumeSize},

		// We don't have a minimum volume size, so we might as well report that.
		// Better explicit than implicit...
		MinimumVolumeSize: &wrapperspb.Int64Value{Value: 0},
	}, nil
}

func (wo *wxone) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
	volumeRes := &csi.ListVolumesResponse{
		Entries: []*csi.ListVolumesResponse_Entry{},
	}

	var (
		startIdx, volumesLength, maxLength int64
		woVolume                           getVolumeListGetVolumeListW1VolumeListResponseMsgW1Volume
	)

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	volumes, err := getVolumeList(ctx, gql, projectID, false)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error listing volumes %v", err))
	}

	sort.Slice(volumes.GetVolumeList.Msg, func(i, j int) bool {
		return volumes.GetVolumeList.Msg[i].Id < volumes.GetVolumeList.Msg[j].Id
	})

	if req.StartingToken == "" {
		req.StartingToken = "1"
	}

	startIdx, err = strconv.ParseInt(req.StartingToken, 10, 32)
	if err != nil {
		return nil, status.Error(codes.Aborted, "The type of startingToken should be integer")
	}

	volumesLength = int64(len(volumes.GetVolumeList.Msg))
	maxLength = int64(req.MaxEntries)

	if maxLength > volumesLength || maxLength <= 0 {
		maxLength = volumesLength
	}

	for index := startIdx - 1; index < volumesLength && index < maxLength; index++ {
		woVolume = volumes.GetVolumeList.Msg[index]
		klog.V(3).Infof("Healthy state: %s Volume: %t", woVolume.Name, true)
		volumeRes.Entries = append(volumeRes.Entries, &csi.ListVolumesResponse_Entry{
			Volume: &csi.Volume{
				VolumeId:      woVolume.Id,
				CapacityBytes: int64(woVolume.Size) * 1024 * 1024 * 1024,
			},
			Status: &csi.ListVolumesResponse_VolumeStatus{
				PublishedNodeIds: []string{woVolume.Id},
				VolumeCondition: &csi.VolumeCondition{
					Abnormal: false,
					Message:  "",
				},
			},
		})
	}

	klog.V(5).Infof("Volumes are: %+v", volumeRes)
	return volumeRes, nil
}

func (wo *wxone) ControllerGetVolume(ctx context.Context, req *csi.ControllerGetVolumeRequest) (*csi.ControllerGetVolumeResponse, error) {
	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	volume, err := getVolume(ctx, gql, req.GetVolumeId(), "", projectID)
	if err != nil {
		// ControllerGetVolume should report abnormal volume condition if volume is not found
		return &csi.ControllerGetVolumeResponse{
			Volume: &csi.Volume{
				VolumeId: req.GetVolumeId(),
			},
			Status: &csi.ControllerGetVolumeResponse_VolumeStatus{
				VolumeCondition: &csi.VolumeCondition{
					Abnormal: true,
					Message:  err.Error(),
				},
			},
		}, nil
	}

	klog.V(3).Infof("Healthy state: %s Volume: %t", volume.GetVolume.Msg.Id, true)
	return &csi.ControllerGetVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volume.GetVolume.Msg.Id,
			CapacityBytes: int64(volume.GetVolume.Msg.Size) * 1024 * 1024 * 1024,
		},
		Status: &csi.ControllerGetVolumeResponse_VolumeStatus{
			PublishedNodeIds: []string{volume.GetVolume.Msg.Id},
			VolumeCondition: &csi.VolumeCondition{
				Abnormal: false,
				Message:  "",
			},
		},
	}, nil
}

func (wo *wxone) ControllerModifyVolume(ctx context.Context, req *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error) {
	if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_MODIFY_VOLUME); err != nil {
		return nil, err
	}

	// Check arguments
	if len(req.VolumeId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID cannot be empty")
	}
	if len(req.MutableParameters) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Mutable parameters cannot be empty")
	}

	// Check if the mutable parameters are in the accepted list
	if err := wo.validateVolumeMutableParameters(req.MutableParameters); err != nil {
		return nil, err
	}

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	_, err = getVolume(ctx, gql, req.GetVolumeId(), "", projectID)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, fmt.Sprintf("error fetching wx one volume %v", err))
	}

	return &csi.ControllerModifyVolumeResponse{}, nil
}

// CreateSnapshot uses tar command to create snapshot for wxone volume. The tar command can quickly create
// archives of entire directories. The host image must have "tar" binaries in /bin, /usr/sbin, or /usr/bin.
func (wo *wxone) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	return nil, status.Error(codes.Unimplemented, "Snapshots are currenlty not supported")
}

func (wo *wxone) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	return nil, status.Error(codes.Unimplemented, "Snapshots are currenlty not supported")
}

func (wo *wxone) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS); err != nil {
		klog.V(3).Infof("invalid list snapshot req: %v", req)
		return nil, err
	}

	var snapshots []*csi.Snapshot
	var (
		ulenSnapshots = int32(len(snapshots))
		maxEntries    = req.MaxEntries
		startingToken int32
		maxToken      = uint32(math.MaxUint32)
	)

	if v := req.StartingToken; v != "" {
		i, err := strconv.ParseUint(v, 10, 32)
		if err != nil {
			return nil, status.Errorf(
				codes.Aborted,
				"startingToken=%d !< int32=%d",
				startingToken, maxToken)
		}
		startingToken = int32(i)
	}

	if startingToken > ulenSnapshots {
		return nil, status.Errorf(
			codes.Aborted,
			"startingToken=%d > len(snapshots)=%d",
			startingToken, ulenSnapshots)
	}

	// Discern the number of remaining entries.
	rem := ulenSnapshots - startingToken

	// If maxEntries is 0 or greater than the number of remaining entries then
	// set maxEntries to the number of remaining entries.
	if maxEntries == 0 || maxEntries > rem {
		maxEntries = rem
	}

	var (
		i       int
		j       = startingToken
		entries = make(
			[]*csi.ListSnapshotsResponse_Entry,
			maxEntries)
	)

	for i = 0; i < len(entries); i++ {
		entries[i] = &csi.ListSnapshotsResponse_Entry{
			Snapshot: snapshots[j],
		}
		j++
	}

	var nextToken string
	if j < ulenSnapshots {
		nextToken = fmt.Sprintf("%d", j)
	}

	return &csi.ListSnapshotsResponse{
		Entries:   entries,
		NextToken: nextToken,
	}, nil
}

func (wo *wxone) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	if !wo.config.EnableVolumeExpansion {
		return nil, status.Error(codes.Unimplemented, "ControllerExpandVolume is not supported")
	}

	volID := req.GetVolumeId()
	if len(volID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}

	capRange := req.GetCapacityRange()
	if capRange == nil {
		return nil, status.Error(codes.InvalidArgument, "Capacity range not provided")
	}

	capacity := int64(capRange.GetRequiredBytes())
	if capacity > wo.config.MaxVolumeSize {
		return nil, status.Errorf(codes.OutOfRange, "Requested capacity %d exceeds maximum allowed %d", capacity, wo.config.MaxVolumeSize)
	}

	gql, projectID, err := wo.api()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "WX-ONE API: %v", err)
	}

	volume, err := getVolume(ctx, gql, req.GetVolumeId(), "", projectID)
	if err != nil {
		return nil, apiError(err, "volume %s", volID)
	}

	want := gibCeil(capacity)
	if volume.GetVolume.Msg.Size < want {
		if _, err := extendVolume(ctx, gql, volID, projectID, want); err != nil {
			return nil, apiError(err, "extend volume %s to %d GiB", volID, want)
		}
	} else {
		want = volume.GetVolume.Msg.Size
	}

	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         int64(want) * gib,
		NodeExpansionRequired: true,
	}, nil
}

// validateVolumeMutableParameters is a helper function to check if the mutable parameters are in the accepted list
func (wo *wxone) validateVolumeMutableParameters(params map[string]string) error {
	if len(wo.config.AcceptedMutableParameterNames) == 0 {
		return nil
	}

	accepts := sets.New(wo.config.AcceptedMutableParameterNames...)
	unsupported := []string{}
	for k := range params {
		if !accepts.Has(k) {
			unsupported = append(unsupported, k)
		}
	}
	if len(unsupported) > 0 {
		return status.Errorf(codes.InvalidArgument, "invalid parameters: %v", unsupported)
	}
	return nil
}

func (wo *wxone) validateControllerServiceRequest(c csi.ControllerServiceCapability_RPC_Type) error {
	if c == csi.ControllerServiceCapability_RPC_UNKNOWN {
		return nil
	}

	for _, cap := range wo.getControllerServiceCapabilities() {
		if c == cap.GetRpc().GetType() {
			return nil
		}
	}
	return status.Errorf(codes.InvalidArgument, "unsupported capability %s", c)
}

func (wo *wxone) getControllerServiceCapabilities() []*csi.ControllerServiceCapability {
	var cl []csi.ControllerServiceCapability_RPC_Type
	cl = []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_GET_VOLUME,
		csi.ControllerServiceCapability_RPC_GET_CAPACITY,
		csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
		// snapshots and clones are not offered yet: the WX-ONE snapshot API
		// is not wired up in this driver
	}
	if wo.config.EnableVolumeExpansion && !wo.config.DisableControllerExpansion {
		cl = append(cl, csi.ControllerServiceCapability_RPC_EXPAND_VOLUME)
	}
	if wo.config.EnableAttach {
		cl = append(cl, csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME)
	}
	if wo.config.EnableControllerModifyVolume {
		cl = append(cl, csi.ControllerServiceCapability_RPC_MODIFY_VOLUME)
	}

	var csc []*csi.ControllerServiceCapability

	for _, cap := range cl {
		csc = append(csc, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: cap,
				},
			},
		})
	}

	return csc
}

// gibCeil answers bytes in whole GiB, rounded up, at least 1.
func gibCeil(bytes int64) int {
	if bytes <= gib {
		return 1
	}
	return int((bytes + gib - 1) / gib)
}
