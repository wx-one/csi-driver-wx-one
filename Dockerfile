FROM golang AS builder
RUN apt-get update && apt-get install -y make musl-dev
WORKDIR /workspace
COPY . .
RUN make

FROM alpine
LABEL maintainers="WXOne"
LABEL description="WXOne Driver"
COPY --from=builder workspace/bin/wxoneplugin /wxoneplugin

# Add util-linux to get a new version of losetup.
RUN apk add util-linux coreutils socat e2fsprogs cryptsetup && apk update && apk upgrade
ENTRYPOINT ["/wxoneplugin"]
