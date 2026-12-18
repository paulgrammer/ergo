# Build context: the cri module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/web ./web

# The node runs next to containerd, runc and the CNI plugins, as on a
# Kubernetes node; the entrypoint starts containerd first.
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        containerd runc containernetworking-plugins iptables ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/cni /etc/cni/net.d /etc/containerd \
    && ln -s /usr/lib/cni /opt/cni/bin \
    && containerd config default > /etc/containerd/config.toml
COPY test/containerd/10-ergo.conflist /etc/cni/net.d/
COPY test/containerd/entrypoint.sh /usr/local/bin/
COPY --from=build /out/web /usr/local/bin/web
ENTRYPOINT ["/usr/local/bin/entrypoint.sh", "/usr/local/bin/web"]
