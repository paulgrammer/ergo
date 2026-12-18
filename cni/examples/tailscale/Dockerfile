# Build context: the repository root (three levels up), for the modules
# the example uses.
FROM golang:1.26 AS build
WORKDIR /src
COPY raft/go.mod raft/go.sum raft/
COPY nebula/go.mod nebula/go.sum nebula/
COPY tailscale/go.mod tailscale/go.sum tailscale/
COPY cri/go.mod cri/go.sum cri/
COPY cni/go.mod cni/go.sum cni/
COPY cni/examples/go.mod cni/examples/go.sum cni/examples/
RUN cd cni/examples && go mod download
COPY raft raft
COPY nebula nebula
COPY tailscale tailscale
COPY cri cri
COPY cni cni
RUN cd cni/examples && CGO_ENABLED=0 go build -o /out/podnet ./tailscale

# The node runs next to containerd, runc and the CNI plugins, as on a
# Kubernetes node; cri's entrypoint starts containerd first. There is no
# CNI configuration: the cni application writes it.
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        containerd runc containernetworking-plugins iproute2 nftables ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/cni /etc/cni/net.d /etc/containerd \
    && ln -s /usr/lib/cni /opt/cni/bin \
    && containerd config default > /etc/containerd/config.toml
COPY cri/test/containerd/entrypoint.sh /usr/local/bin/
COPY --from=build /out/podnet /usr/local/bin/podnet
ENTRYPOINT ["/usr/local/bin/entrypoint.sh", "/usr/local/bin/podnet"]
