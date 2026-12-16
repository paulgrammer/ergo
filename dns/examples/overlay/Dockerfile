# Build context: the repository root, for the dns and nebula modules.
FROM golang:1.26 AS build
WORKDIR /src
COPY dns/go.mod dns/go.sum dns/
COPY nebula/go.mod nebula/go.sum nebula/
COPY dns/examples/overlay/go.mod dns/examples/overlay/go.sum dns/examples/overlay/
RUN cd dns/examples/overlay && go mod download
COPY dns dns
COPY nebula nebula
RUN cd dns/examples/overlay && CGO_ENABLED=0 go build -o /out/overlay .

FROM debian:bookworm-slim
# curl and dig, to use the names; iproute2, to look at the tun interface.
RUN apt-get update && apt-get install -y --no-install-recommends curl dnsutils iproute2 iputils-ping \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/overlay /usr/local/bin/overlay
ENTRYPOINT ["/usr/local/bin/overlay"]
