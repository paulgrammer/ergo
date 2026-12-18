# Build context: the csi module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/selfcontained ./selfcontained

# The plugin ships in the node's image: the application starts it.
FROM registry.k8s.io/sig-storage/hostpathplugin:v1.15.0 AS driver

FROM debian:bookworm-slim
COPY --from=driver /hostpathplugin /usr/local/bin/hostpathplugin
COPY --from=build /out/selfcontained /usr/local/bin/selfcontained
ENTRYPOINT ["/usr/local/bin/selfcontained"]
