# A node of the pod network: containerd, runc and the CNI plugins, as in
# cri/test/containerd, but no CNI configuration (the cni application
# writes it), and the integration test built in. Build context: the
# repository root, for the modules cni uses.
FROM golang:1.26 AS build
WORKDIR /src
COPY raft/go.mod raft/go.sum raft/
COPY nebula/go.mod nebula/go.sum nebula/
COPY tailscale/go.mod tailscale/go.sum tailscale/
COPY cri/go.mod cri/go.sum cri/
COPY cni/go.mod cni/go.sum cni/
RUN cd cni && go mod download
COPY raft raft
COPY nebula nebula
COPY tailscale tailscale
COPY cri cri
COPY cni cni
RUN cd cni && CGO_ENABLED=0 go test -c -tags integration -o /out/cni.test .

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        containerd runc containernetworking-plugins iproute2 nftables ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/cni /etc/cni/net.d /etc/containerd \
    && ln -s /usr/lib/cni /opt/cni/bin \
    && containerd config default > /etc/containerd/config.toml
COPY cri/test/containerd/entrypoint.sh /usr/local/bin/
COPY --from=build /out/cni.test /usr/local/bin/cni.test
