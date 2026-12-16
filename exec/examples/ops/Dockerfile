# Build context: the exec module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/ops ./ops

FROM debian:bookworm-slim
# uptime and top for the named commands.
RUN apt-get update && apt-get install -y --no-install-recommends procps && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ops /usr/local/bin/ops
ENTRYPOINT ["/usr/local/bin/ops"]
