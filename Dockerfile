FROM golang AS builder
RUN apt-get update && apt-get install -y make musl-dev
WORKDIR /workspace
COPY . .
RUN make
# RUN cd /workspace/cmd/wxoneplugin && \
# CGO_ENABLED=0 && \
# GOOS= && \
# GOARCH= && \
# go mod tidy && \
# go mod vendor && \
# go build -a -ldflags ' -extldflags "-static"' -o /workapace/bin/wxoneplugin .

FROM alpine
LABEL maintainers="WXOne"
LABEL description="WXOne Driver"
COPY --from=builder workspace/bin/wxoneplugin /wxoneplugin

# Add util-linux to get a new version of losetup.
RUN apk add util-linux coreutils socat e2fsprogs cryptsetup && apk update && apk upgrade
ENTRYPOINT ["/wxoneplugin"]
