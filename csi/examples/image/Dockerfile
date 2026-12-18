# Build context: the csi module (two levels up), with the cri module as the
# build context "cri", for the replace in examples/go.mod.
FROM golang:1.26 AS build
WORKDIR /src/csi
COPY --from=cri go.mod go.sum /src/cri/
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY --from=cri . /src/cri/
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/image ./image

# The node runs next to containerd and runc, as on a Kubernetes node, set up
# as in the cri application's own test; the entrypoint starts containerd,
# makes the mounts shared, then starts the node.
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        containerd runc containernetworking-plugins iptables ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/cni /etc/cni/net.d /etc/containerd \
    && ln -s /usr/lib/cni /opt/cni/bin \
    && containerd config default > /etc/containerd/config.toml
COPY --from=cri test/containerd/10-ergo.conflist /etc/cni/net.d/
COPY --from=cri test/containerd/entrypoint.sh /usr/local/bin/
COPY --from=build /out/image /usr/local/bin/image
ENTRYPOINT ["/usr/local/bin/entrypoint.sh", "sh", "-c", "mount --make-rshared / && exec /usr/local/bin/image \"$@\"", "image"]
