# Build context: the repository (four levels up): exec uses the cri module
# next to it.
FROM golang:1.26 AS build
WORKDIR /src
COPY cri/go.mod cri/go.sum cri/
COPY exec/go.mod exec/go.sum exec/
COPY exec/examples/go.mod exec/examples/go.sum exec/examples/
RUN cd exec/examples && go mod download
COPY cri cri
COPY exec exec
RUN cd exec/examples && CGO_ENABLED=0 go build -o /out/ops ./ops

# uptime and top for the named commands. containerd, runc and the CNI
# plugins for a host with -containers, which starts with the entrypoint
# that starts containerd first.
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        procps containerd runc containernetworking-plugins iptables ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/cni /etc/cni/net.d /etc/containerd \
    && ln -s /usr/lib/cni /opt/cni/bin \
    && containerd config default > /etc/containerd/config.toml
COPY exec/test/containerd/10-ergo.conflist /etc/cni/net.d/
COPY exec/test/containerd/entrypoint.sh /usr/local/bin/
COPY --from=build /out/ops /usr/local/bin/ops
ENTRYPOINT ["/usr/local/bin/ops"]
