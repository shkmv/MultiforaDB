# MultiforaDB in a container.
#
#   docker build -f deploy/Dockerfile -t multiforadb .
#   docker run --rm -p 127.0.0.1:27017:27017 -v multifora-data:/data multiforadb
#
# **Note the published port is bound to 127.0.0.1.** `-p 27017:27017` would
# publish on every interface, and this server has no TLS. Put a terminating
# proxy in front, or keep the port on the host's loopback as above.
#
# Two stages so the shipped image carries no toolchain: the builder fetches the
# pinned Zig, the runtime is distroless-ish scratch over the static musl binary.

FROM alpine:3.20 AS build
ARG ZIG_VERSION=0.17.0
ARG TARGETARCH
RUN apk add --no-cache curl xz
WORKDIR /src
# musl-static means the runtime stage needs no libc at all.
RUN case "$TARGETARCH" in \
      amd64) ZARCH=x86_64 ;; \
      arm64) ZARCH=aarch64 ;; \
      *) echo "unsupported arch: $TARGETARCH" >&2; exit 1 ;; \
    esac && \
    curl -fsSL "https://ziglang.org/download/${ZIG_VERSION}/zig-${ZARCH}-linux-${ZIG_VERSION}.tar.xz" \
      -o /tmp/zig.tar.xz && \
    mkdir -p /opt/zig && tar -xJf /tmp/zig.tar.xz -C /opt/zig --strip-components=1
ENV PATH="/opt/zig:${PATH}"
COPY . /src
RUN case "$TARGETARCH" in \
      amd64) ZTARGET=x86_64-linux-musl ;; \
      arm64) ZTARGET=aarch64-linux-musl ;; \
    esac && \
    zig build -Dtarget=$ZTARGET -Doptimize=fast --prefix /out
# Docker initializes a new named volume from the image directory's ownership.
# A scratch image's implicit /data would be root-owned and nobody could open it.
RUN mkdir -p /out/data && chmod 0700 /out/data

FROM scratch
COPY --from=build /out/bin/multiforadb /multiforadb
COPY --from=build --chown=65534:65534 /out/data /data
# The database lives here; mount a volume over it or the data dies with the
# container, which is the one mistake this image can make on your behalf.
VOLUME ["/data"]
EXPOSE 27017
# 65534:65534 is nobody:nogroup. The data volume must be writable by it:
#   docker run -v multifora-data:/data ...   (a named volume inherits this)
USER 65534:65534
# The server is PID 1, so `docker stop`'s SIGTERM reaches it directly and the
# clean-shutdown path runs. No init shim is needed for that.
STOPSIGNAL SIGTERM
ENTRYPOINT ["/multiforadb"]
# --drain-ms below `docker stop`'s default 10s grace, so the drain and the
# checkpoint both finish before the SIGKILL.
CMD ["--bind", "0.0.0.0", \
     "--port", "27017", \
     "--db", "/data/multifora.log", \
     "--log-level", "info", \
     "--drain-ms", "7000"]
