# containerd with runc and the CNI plugins, and a bridge network for the
# pods: what a node running the cri application needs. Build context: the
# cri module.
FROM golang:1.26
RUN apt-get update && apt-get install -y --no-install-recommends \
        containerd runc containernetworking-plugins iptables \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/cni /etc/cni/net.d /etc/containerd \
    && ln -s /usr/lib/cni /opt/cni/bin \
    && containerd config default > /etc/containerd/config.toml
COPY test/containerd/10-ergo.conflist /etc/cni/net.d/
COPY test/containerd/entrypoint.sh /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
