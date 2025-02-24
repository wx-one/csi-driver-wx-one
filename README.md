# CSI WX-ONE Driver

This repository hosts the CSI WX-ONE driver and all of its build and dependent configuration files to deploy the driver.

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
cd internal/controller
go run -mod=mod github.com/Khan/genqlient
```

## Pre-requisite
- Kubernetes cluster
- Running version 1.17 or later
- Access to terminal with `kubectl` installed

## Deployment
[Deployment for Kubernetes 1.17 and later](docs/deploy-1.17-and-later.md)

## Examples
The following examples assume that the CSI wxone driver has been deployed and validated:
- [Volume snapshots](docs/example-snapshots-1.17-and-later.md)
- [Inline ephemeral volumes](docs/example-ephemeral.md)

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

