# CSI WX-ONE Driver

This repository hosts the CSI WX-ONE driver and all of its build and dependent configuration files to deploy the driver.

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
kind create cluster --config kind.yaml

docker build -t registry.k8s.io/wx-one/wxoneplugin:v1.15.0 .

kind load docker-image registry.k8s.io/wx-one/wxoneplugin:v1.15.0 --name csi-driver-test
```


## Development

### Updating sidecar images
The `deploy/` directory contains manifests for deploying the CSI wxone driver for different Kubernetes versions.

If you want to update the image versions used in these manifests, you can do so with the following command from the root directory:

```shell
hack/bump-image-versions.sh
```

