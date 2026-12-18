# Build context: the csi module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/hostpath ./hostpath

FROM debian:bookworm-slim
COPY --from=build /out/hostpath /usr/local/bin/hostpath
ENTRYPOINT ["/usr/local/bin/hostpath"]
