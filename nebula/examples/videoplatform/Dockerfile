# Build context: the nebula module (two levels up), which holds the library
# and the examples module.
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY examples/go.mod examples/go.sum examples/
RUN cd examples && go mod download
COPY . .
RUN cd examples && CGO_ENABLED=0 go build -o /out/node ./videoplatform/cmd/node

FROM debian:bookworm-slim
ARG TARGETARCH
ARG SHAKA_VERSION=v3.9.3
# ffmpeg (bookworm's build decodes AV1 with dav1d and encodes H.264 with
# x264) for the transcoder, Shaka Packager for the packager.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ffmpeg ca-certificates curl iproute2 \
 && rm -rf /var/lib/apt/lists/*
RUN case "${TARGETARCH}" in arm64) arch=arm64 ;; *) arch=x64 ;; esac \
 && curl -fsSL -o /usr/local/bin/packager \
    "https://github.com/shaka-project/shaka-packager/releases/download/${SHAKA_VERSION}/packager-linux-${arch}" \
 && chmod +x /usr/local/bin/packager
# A 720p test pattern with a tone, generated here: a local input with audio,
# worth several renditions. Other inputs are given to jobs as URLs.
RUN mkdir -p /media \
 && ffmpeg -hide_banner -loglevel error -f lavfi -i testsrc2=size=1280x720:rate=30 \
    -f lavfi -i sine=frequency=440:sample_rate=48000 -t 30 \
    -c:v libx264 -preset veryfast -pix_fmt yuv420p -c:a aac -shortest /media/testsrc.mp4
COPY --from=build /out/node /usr/local/bin/node
ENTRYPOINT ["/usr/local/bin/node"]
