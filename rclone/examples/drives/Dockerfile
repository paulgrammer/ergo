# Build context: the rclone module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/drives ./drives

FROM debian:bookworm-slim
# fuse3 is the kernel's FUSE mount helper (fusermount3), not rclone.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates fuse3 \
 && rm -rf /var/lib/apt/lists/* \
 && echo user_allow_other >> /etc/fuse.conf
COPY --from=build /out/drives /usr/local/bin/drives
ENTRYPOINT ["/usr/local/bin/drives"]
