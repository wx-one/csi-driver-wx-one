# CSI WX-ONE Driver

This repository hosts the CSI WX-ONE driver and all of its build and dependent configuration files to deploy the driver.

## Production

In WX-ONE Managed Kubernetes the driver is the add-on "WX-ONE CSI": the
platform installs it, makes a project API key for it that may only handle
volumes, and rotates and revokes that key. `deploy/production/` holds the
same objects for a manual install.

- **Controller** (Deployment, `--mode=controller`): provisioner, attacher,
  resizer; the only part that talks to the WX-ONE API.
- **Node** (DaemonSet, `--mode=node`): stages, mounts, LUKS, resize of the
  filesystem; no API access and no credentials. The node id is the
  Kubernetes node name, which must equal the name of its WX-ONE instance.

### Credentials

The controller reads `username`, `password`, `projectId`, `apiUrl` and
optionally `keyId` from the files in `--credentials-dir` (a Secret mounted
as a directory, never with `subPath`). It polls them every
`--credentials-poll` (10s) and logs in again when they change, so a
rotated key is used without a restart; the key id it logged in with is
shown on its pod as the annotation `wx.one/credential-key-id`, which the
platform waits for before it revokes the old key. Flags (`--api-url`,
`--project-id`) win over the files, the files over the environment
(`WX_ONE_HOST`, `WX_ONE_USERNAME`, `WX_ONE_PASSWORD`, `WX_ONE_KEY_ID`,
`WX_ONE_PROJECT_ID`), which stays for development.

### Storage classes and reclaim

- `wxone-ssd`: reclaim policy Delete
- `wxone-ssd-retain`: reclaim policy Retain
- `wxone-ssd-encrypted`: LUKS with the passphrase from a Secret named like
  the PVC in its namespace (key `CRYPTO_KEY_VALUE`)

Removing the driver deletes neither PersistentVolumes nor WX-ONE volumes;
the CSIDriver object stays, so PVs keep their driver. Without the driver,
volumes cannot be attached, detached or deleted; a PV with reclaim policy
Delete whose claim is deleted meanwhile stays Released until the driver is
back. Snapshots and clones are not supported yet.

### Image

Releases are published as `ghcr.io/wx-one/csi-driver-wx-one:<tag>` by the
GitHub Actions release workflow on every tag, with SBOM and provenance
attestations, a cosign signature and an SPDX SBOM on the GitHub Release.

## Development

## Quick Start

```bash
# in wxone create two instances with the following names for testing volume attachments:

- csi-driver-test-worker
- csi-driver-test-worker2

# create local k8s cluster

kind create cluster --config kind.yaml

# build and load docker image to cluster

docker build -t registry.k8s.io/wx-one/wxoneplugin:v1.15.0 .

kind load docker-image registry.k8s.io/wx-one/wxoneplugin:v1.15.0 --name csi-driver-test

# deploy csi driver

cd deploy/kubernetes-latest

export WX_ONE_HOST=http://host.docker.internal:5000 // assuming api gateway runs on localhost:5000
export WX_ONE_USERNAME=xxxx // api key username
export WX_ONE_PASSWORD=xxxx // api key password

./deploy.sh

# deploy sample volumes

cd ../..
kubectl apply -f examples/csi-storageclass.yaml
kubectl apply -f examples/csi-encryption-secret.yaml
kubectl apply -f examples/csi-pvc.yaml
kubectl apply -f examples/csi-app.yaml
```

#### Add new graphql queries/mutations or update schema

- for schema updates update file `pkg/wxone/schema.graphql` (it contains `customerSchema.gql` concatenated with `commonSchema.gql`)
  ```
  cat ../api-gateway/lib/graphql/commonSchema.gql > pkg/wxone/schema.graphql && \
  echo "" >> pkg/wxone/schema.graphql && \
  cat ../api-gateway/lib/graphql/customerSchema.gql >> pkg/wxone/schema.graphql
  ```
- to add or update queries and mutations add them to the file `pkg/wxone/genqlient.graphql`
- to add additional go bindings for types update `pkg/wxone/genqlient.yaml` (for a complete list of configuration options see https://github.com/Khan/genqlient/blob/main/docs/genqlient.yaml)

after updating run

```
cd pkg/wxone
go run -mod=mod github.com/Khan/genqlient
```

## Building the binaries

If you want to build the driver yourself, you can do so with the following command from the root directory:

```shell
make
```

## Development

### Updating sidecar images

The `deploy/` directory contains manifests for deploying the CSI wxone driver for different Kubernetes versions.

If you want to update the image versions used in these manifests, you can do so with the following command from the root directory:

```shell
hack/bump-image-versions.sh
```
