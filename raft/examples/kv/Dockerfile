# Build context: the raft module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/kv ./kv

FROM debian:bookworm-slim
COPY --from=build /out/kv /usr/local/bin/kv
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/kv"]
