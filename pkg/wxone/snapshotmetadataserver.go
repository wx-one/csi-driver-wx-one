/*
Copyright 2024 The Kubernetes Authors.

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
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultMaxResults = 256

func (wo *wxone) GetMetadataAllocated(req *csi.GetMetadataAllocatedRequest, stream csi.SnapshotMetadata_GetMetadataAllocatedServer) error {
	return status.Error(codes.Unimplemented, "Snapshot Metadata is currently not available")
}

func (wo *wxone) GetMetadataDelta(req *csi.GetMetadataDeltaRequest, stream csi.SnapshotMetadata_GetMetadataDeltaServer) error {
	return status.Error(codes.Unimplemented, "Snapshot Metadata is currently not available")
}

func sendGetMetadataDeltaResponse(
	stream csi.SnapshotMetadata_GetMetadataDeltaServer,
	volSize int64,
	blockMetadataType csi.BlockMetadataType,
	cb []*csi.BlockMetadata,
) error {
	if len(cb) == 0 {
		return nil
	}
	resp := csi.GetMetadataDeltaResponse{
		BlockMetadataType:   blockMetadataType,
		VolumeCapacityBytes: volSize,
		BlockMetadata:       cb,
	}
	return stream.Send(&resp)
}

func sendGetMetadataAllocatedResponse(
	stream csi.SnapshotMetadata_GetMetadataAllocatedServer,
	volSize int64,
	blockMetadataType csi.BlockMetadataType,
	cb []*csi.BlockMetadata,
) error {
	if len(cb) == 0 {
		return nil
	}
	resp := csi.GetMetadataAllocatedResponse{
		BlockMetadataType:   blockMetadataType,
		VolumeCapacityBytes: volSize,
		BlockMetadata:       cb,
	}
	return stream.Send(&resp)
}
