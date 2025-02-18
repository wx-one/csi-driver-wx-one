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
	"os"
	"sort"
	"strconv"

	"github.com/pborman/uuid"
	"golang.org/x/net/context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	"github.com/wx-one/csi-driver-wx-one/pkg/state"
)

const (
	deviceID = "deviceID"
)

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

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	// Need to check for already existing volume name, and if found
	// check for the requested capacity and already allocated capacity
	if exVol, err := getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, "", req.GetName(), project.GetDefaultProject.Msg.Id); err == nil {
		// Since err is nil, it means the volume with the same name already exists
		// need to check if the size of existing volume is the same as in new
		// request

		existingVolumeSize := int64(exVol.GetVolume.Msg.Size * 1024 * 1024 * 1024)

		if existingVolumeSize < capacity || existingVolumeSize > capacity {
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
	capacityGigabytes := int(float64(capacity) / (1024 * 1024 * 1024))
	vol, err := createVolume(wxOneClients.ctx, wxOneClients.graphqlClient, req.GetName(), project.GetDefaultProject.Msg.Id, capacityGigabytes, W1VolumeType(kind))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "Error creating volume in wx one: %v", err)
	}
	klog.V(4).Infof("created wx one volume %s", vol.CreateVolume.Msg.Id)

	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:           vol.CreateVolume.Msg.Id,
			CapacityBytes:      req.GetCapacityRange().GetRequiredBytes(),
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

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	_, err = getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, volId, "", project.GetDefaultProject.Msg.Id)
	if err != nil {
		// Volume not found: might have already deleted
		return &csi.DeleteVolumeResponse{}, nil
	}

	if _, err := deleteVolume(wxOneClients.ctx, wxOneClients.graphqlClient, volId, project.GetDefaultProject.Msg.Id); err != nil {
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

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	if _, err = getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, req.GetVolumeId(), "", project.GetDefaultProject.Msg.Id); err != nil {
		return nil, err
	}

	for _, cap := range req.GetVolumeCapabilities() {
		if cap.GetMount() == nil && cap.GetBlock() == nil {
			return nil, status.Error(codes.InvalidArgument, "cannot have both mount and block access type be undefined")
		}

		// TODO check capabilities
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

	if req.NodeId != wo.config.NodeID {
		return nil, status.Errorf(codes.NotFound, "Not matching Node ID %s to wxone Node ID %s", req.NodeId, wo.config.NodeID)
	}

	klog.V(3).Infof("Request to attach Volume %s to NodeId %s", req.VolumeId, req.NodeId)

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error initializing wx one clients %v", err)
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error fetching wx one default proejct %v", err)
	}

	vol, err := getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, req.VolumeId, "", project.GetDefaultProject.Msg.Id)
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}

	instance, err := getInstance(wxOneClients.ctx, wxOneClients.graphqlClient, "", req.NodeId, project.GetDefaultProject.Msg.Id)
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}

	_, err = attachVolumeToInstance(wxOneClients.ctx, wxOneClients.graphqlClient, vol.GetVolume.Msg.Id, project.GetDefaultProject.Msg.Id, instance.GetInstance.Msg.Id, "")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "Error attaching volume %s to node %s: %v", req.VolumeId, req.NodeId, err.Error())
	}

	klog.V(3).Infof("Volume %s attached successfull to NodeId %s", req.VolumeId, req.NodeId)

	return &csi.ControllerPublishVolumeResponse{
		PublishContext: map[string]string{},
	}, nil
}

func (wo *wxone) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	if !wo.config.EnableAttach {
		return nil, status.Error(codes.Unimplemented, "ControllerUnpublishVolume is not supported")
	}

	if len(req.VolumeId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID cannot be empty")
	}

	// Empty node id is not a failure as per Spec
	if req.NodeId != "" && req.NodeId != wo.config.NodeID {
		return nil, status.Errorf(codes.NotFound, "Node ID %s does not match to expected Node ID %s", req.NodeId, wo.config.NodeID)
	}

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	_, err = getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, req.VolumeId, "", project.GetDefaultProject.Msg.Id)
	if err != nil {
		// Not an error: a non-existent volume is not published.
		// See also https://github.com/kubernetes-csi/external-attacher/pull/165
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}

	volumeAttachment, err := getVolumeAttachment(wxOneClients.ctx, wxOneClients.graphqlClient, req.VolumeId, project.GetDefaultProject.Msg.Id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one volume attachment %v", err))
	}
	_, err = detachVolumeFromInstance(wxOneClients.ctx, wxOneClients.graphqlClient, req.VolumeId, project.GetDefaultProject.Msg.Id, volumeAttachment.GetVolumeAttachment.Msg.Id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error detaching wx one volume from instance %v", err))
	}

	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

func (wo *wxone) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	// Lock before acting on global state. A production-quality
	// driver might use more fine-grained locking.
	wo.mutex.Lock()
	defer wo.mutex.Unlock()

	// Topology and capabilities are irrelevant. We only
	// distinguish based on the "kind" parameter, if at all.
	// Without configured capacity, we just have the maximum size.
	available := wo.config.MaxVolumeSize
	if wo.config.Capacity.Enabled() {
		// Empty "kind" will return "zero capacity". There is no fallback
		// to some arbitrary kind here because in practice it always should
		// be set.
		kind := req.GetParameters()[storageKind]
		quantity := wo.config.Capacity[kind]
		allocated := wo.sumVolumeSizes(kind)
		available = quantity.Value() - allocated
	}
	maxVolumeSize := wo.config.MaxVolumeSize
	if maxVolumeSize > available {
		maxVolumeSize = available
	}

	return &csi.GetCapacityResponse{
		AvailableCapacity: available,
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

	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	volumes, err := getVolumeList(wxOneClients.ctx, wxOneClients.graphqlClient, project.GetDefaultProject.Msg.Id, false)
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
		healthy, msg := wo.doHealthCheckInControllerSide(woVolume.Id)
		klog.V(3).Infof("Healthy state: %s Volume: %t", woVolume.Name, healthy)
		volumeRes.Entries = append(volumeRes.Entries, &csi.ListVolumesResponse_Entry{
			Volume: &csi.Volume{
				VolumeId:      woVolume.Id,
				CapacityBytes: int64(woVolume.Size) * 1024 * 1024 * 1024,
			},
			Status: &csi.ListVolumesResponse_VolumeStatus{
				PublishedNodeIds: []string{woVolume.Id},
				VolumeCondition: &csi.VolumeCondition{
					Abnormal: !healthy,
					Message:  msg,
				},
			},
		})
	}

	klog.V(5).Infof("Volumes are: %+v", volumeRes)
	return volumeRes, nil
}

func (wo *wxone) ControllerGetVolume(ctx context.Context, req *csi.ControllerGetVolumeRequest) (*csi.ControllerGetVolumeResponse, error) {
	wxOneClients, err := NewWXOneClients()
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error initializing wx one clients %v", err))
	}

	project, err := getDefaultProject(wxOneClients.ctx, wxOneClients.graphqlClient)
	if err != nil {
		return nil, status.Errorf(codes.Internal, fmt.Sprintf("error fetching wx one default proejct %v", err))
	}

	volume, err := getVolume(wxOneClients.ctx, wxOneClients.graphqlClient, req.GetVolumeId(), "", project.GetDefaultProject.Msg.Id)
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

	healthy, msg := wo.doHealthCheckInControllerSide(req.GetVolumeId())
	klog.V(3).Infof("Healthy state: %s Volume: %t", volume.GetVolume.Msg.Id, healthy)
	return &csi.ControllerGetVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volume.GetVolume.Msg.Id,
			CapacityBytes: int64(volume.GetVolume.Msg.Size) * 1024 * 1024 * 1024,
		},
		Status: &csi.ControllerGetVolumeResponse_VolumeStatus{
			PublishedNodeIds: []string{volume.GetVolume.Msg.Id},
			VolumeCondition: &csi.VolumeCondition{
				Abnormal: !healthy,
				Message:  msg,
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

	// Lock before acting on global state. A production-quality
	// driver might use more fine-grained locking.
	wo.mutex.Lock()
	defer wo.mutex.Unlock()

	// Get the volume
	_, err := wo.state.GetVolumeByID(req.VolumeId)
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}

	return &csi.ControllerModifyVolumeResponse{}, nil
}

// CreateSnapshot uses tar command to create snapshot for wxone volume. The tar command can quickly create
// archives of entire directories. The host image must have "tar" binaries in /bin, /usr/sbin, or /usr/bin.
func (wo *wxone) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT); err != nil {
		klog.V(3).Infof("invalid create snapshot req: %v", req)
		return nil, err
	}

	if len(req.GetName()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Name missing in request")
	}
	// Check arguments
	if len(req.GetSourceVolumeId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "SourceVolumeId missing in request")
	}

	// Lock before acting on global state. A production-quality
	// driver might use more fine-grained locking.
	wo.mutex.Lock()
	defer wo.mutex.Unlock()

	// Need to check for already existing snapshot name, and if found check for the
	// requested sourceVolumeId and sourceVolumeId of snapshot that has been created.
	if exSnap, err := wo.state.GetSnapshotByName(req.GetName()); err == nil {
		// Since err is nil, it means the snapshot with the same name already exists need
		// to check if the sourceVolumeId of existing snapshot is the same as in new request.
		if exSnap.VolID == req.GetSourceVolumeId() {
			// same snapshot has been created.
			return &csi.CreateSnapshotResponse{
				Snapshot: &csi.Snapshot{
					SnapshotId:     exSnap.Id,
					SourceVolumeId: exSnap.VolID,
					CreationTime:   exSnap.CreationTime,
					SizeBytes:      exSnap.SizeBytes,
					ReadyToUse:     exSnap.ReadyToUse,
				},
			}, nil
		}
		return nil, status.Errorf(codes.AlreadyExists, "snapshot with the same name: %s but with different SourceVolumeId already exist", req.GetName())
	}

	volumeID := req.GetSourceVolumeId()
	wxoneVolume, err := wo.state.GetVolumeByID(volumeID)
	if err != nil {
		return nil, err
	}

	snapshotID := uuid.NewUUID().String()
	creationTime := timestamppb.Now()
	file := wo.getSnapshotPath(snapshotID)
	opts, err := optionsFromParameters(wxoneVolume, req.Parameters)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume snapshot class parameters: %s", err.Error())
	}

	if err := wo.createSnapshotFromVolume(wxoneVolume, file, opts...); err != nil {
		return nil, err
	}

	klog.V(4).Infof("create volume snapshot %s", file)
	snapshot := state.Snapshot{}
	snapshot.Name = req.GetName()
	snapshot.Id = snapshotID
	snapshot.VolID = volumeID
	snapshot.Path = file
	snapshot.CreationTime = creationTime
	snapshot.SizeBytes = wxoneVolume.VolSize
	snapshot.ReadyToUse = true

	if err := wo.state.UpdateSnapshot(snapshot); err != nil {
		return nil, err
	}
	return &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SnapshotId:     snapshot.Id,
			SourceVolumeId: snapshot.VolID,
			CreationTime:   snapshot.CreationTime,
			SizeBytes:      snapshot.SizeBytes,
			ReadyToUse:     snapshot.ReadyToUse,
		},
	}, nil
}

func (wo *wxone) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	// Check arguments
	if len(req.GetSnapshotId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Snapshot ID missing in request")
	}

	if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT); err != nil {
		klog.V(3).Infof("invalid delete snapshot req: %v", req)
		return nil, err
	}
	snapshotID := req.GetSnapshotId()

	// Lock before acting on global state. A production-quality
	// driver might use more fine-grained locking.
	wo.mutex.Lock()
	defer wo.mutex.Unlock()

	// If the snapshot has a GroupSnapshotID, deletion is not allowed and should return InvalidArgument.
	if snapshot, err := wo.state.GetSnapshotByID(snapshotID); err != nil && snapshot.GroupSnapshotID != "" {
		return nil, status.Errorf(codes.InvalidArgument, "Snapshot with ID %s is part of groupsnapshot %s", snapshotID, snapshot.GroupSnapshotID)
	}

	klog.V(4).Infof("deleting snapshot %s", snapshotID)
	path := wo.getSnapshotPath(snapshotID)
	os.RemoveAll(path)
	if err := wo.state.DeleteSnapshot(snapshotID); err != nil {
		return nil, err
	}
	return &csi.DeleteSnapshotResponse{}, nil
}

func (wo *wxone) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if err := wo.validateControllerServiceRequest(csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS); err != nil {
		klog.V(3).Infof("invalid list snapshot req: %v", req)
		return nil, err
	}

	// Lock before acting on global state. A production-quality
	// driver might use more fine-grained locking.
	wo.mutex.Lock()
	defer wo.mutex.Unlock()

	// case 1: SnapshotId is not empty, return snapshots that match the snapshot id,
	// none if not found.
	if len(req.GetSnapshotId()) != 0 {
		snapshotID := req.SnapshotId
		if snapshot, err := wo.state.GetSnapshotByID(snapshotID); err == nil {
			return convertSnapshot(snapshot), nil
		}
		return &csi.ListSnapshotsResponse{}, nil
	}

	// case 2: SourceVolumeId is not empty, return snapshots that match the source volume id,
	// none if not found.
	if len(req.GetSourceVolumeId()) != 0 {
		for _, snapshot := range wo.state.GetSnapshots() {
			if snapshot.VolID == req.SourceVolumeId {
				return convertSnapshot(snapshot), nil
			}
		}
		return &csi.ListSnapshotsResponse{}, nil
	}

	var snapshots []*csi.Snapshot
	// case 3: no parameter is set, so we return all the snapshots.
	woSnapshots := wo.state.GetSnapshots()
	sort.Slice(woSnapshots, func(i, j int) bool {
		return woSnapshots[i].Id < woSnapshots[j].Id
	})

	for _, snap := range woSnapshots {
		snapshot := &csi.Snapshot{
			SnapshotId:      snap.Id,
			SourceVolumeId:  snap.VolID,
			CreationTime:    snap.CreationTime,
			SizeBytes:       snap.SizeBytes,
			ReadyToUse:      snap.ReadyToUse,
			GroupSnapshotId: snap.GroupSnapshotID,
		}
		snapshots = append(snapshots, snapshot)
	}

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

	// Lock before acting on global state. A production-quality
	// driver might use more fine-grained locking.
	wo.mutex.Lock()
	defer wo.mutex.Unlock()

	exVol, err := wo.state.GetVolumeByID(volID)
	if err != nil {
		return nil, err
	}

	if exVol.VolSize < capacity {
		exVol.VolSize = capacity
		if err := wo.state.UpdateVolume(exVol); err != nil {
			return nil, err
		}
	}

	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         exVol.VolSize,
		NodeExpansionRequired: true,
	}, nil
}

func convertSnapshot(snap state.Snapshot) *csi.ListSnapshotsResponse {
	entries := []*csi.ListSnapshotsResponse_Entry{
		{
			Snapshot: &csi.Snapshot{
				SnapshotId:      snap.Id,
				SourceVolumeId:  snap.VolID,
				CreationTime:    snap.CreationTime,
				SizeBytes:       snap.SizeBytes,
				ReadyToUse:      snap.ReadyToUse,
				GroupSnapshotId: snap.GroupSnapshotID,
			},
		},
	}

	rsp := &csi.ListSnapshotsResponse{
		Entries: entries,
	}

	return rsp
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
	if !wo.config.Ephemeral {
		cl = []csi.ControllerServiceCapability_RPC_Type{
			csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
			csi.ControllerServiceCapability_RPC_GET_VOLUME,
			csi.ControllerServiceCapability_RPC_GET_CAPACITY,
			csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
			csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
			csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
			csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
			csi.ControllerServiceCapability_RPC_VOLUME_CONDITION,
			csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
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
