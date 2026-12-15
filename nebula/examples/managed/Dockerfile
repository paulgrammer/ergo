# Build context: the nebula module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/managed ./managed

FROM debian:bookworm-slim
# ping and curl, to use the network from the hosts.
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 iputils-ping curl python3-minimal \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/managed /usr/local/bin/managed
ENTRYPOINT ["/usr/local/bin/managed"]
