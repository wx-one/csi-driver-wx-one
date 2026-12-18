FROM golang:1.23.4-bookworm AS builder
ARG VERSION=dev
WORKDIR /workspace
COPY . .
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath \
      -ldflags "-s -w -X main.version=${VERSION} -extldflags -static" \
      -o /workspace/bin/wxoneplugin ./cmd/wxoneplugin

FROM alpine:3.22
LABEL maintainers="WX-ONE"
LABEL description="WX-ONE CSI driver"
# mount/losetup (util-linux), mkfs/resize2fs (e2fsprogs), xfs_growfs
# (xfsprogs-extra), LUKS (cryptsetup)
RUN apk add --no-cache util-linux coreutils e2fsprogs e2fsprogs-extra xfsprogs xfsprogs-extra cryptsetup
COPY --from=builder /workspace/bin/wxoneplugin /wxoneplugin
ENTRYPOINT ["/wxoneplugin"]
