# Build context: the secrets module (two levels up).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
# secrets_cloud compiles the AWS, Google and Azure backends in.
RUN cd examples && CGO_ENABLED=0 go build -tags secrets_cloud -o /out/cloud ./cloud

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/cloud /usr/local/bin/cloud-example
ENTRYPOINT ["/usr/local/bin/cloud-example"]
