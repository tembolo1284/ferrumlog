# The ferrumlog node image: fl-server, with fl beside it for looking in.
#
# Build it from the root of the repository:
#
#   docker build -f deploy/docker/Dockerfile -t ferrumlog:local .
#
# Run with no arguments it is a single node. Anything after the image
# name is passed to fl-server, so a cluster member is started with
# --node-id and --peers as usual.

FROM rust:1-slim-trixie AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p fl-server -p fl-cli

FROM debian:trixie-slim

# The node runs as an unprivileged user with a fixed id, so that a host
# directory mounted as the data directory can be given to it with
# chown 10001. The id needs no entry in /etc/passwd.
RUN mkdir -p /var/lib/ferrumlog \
    && chown 10001:10001 /var/lib/ferrumlog

COPY --from=build /src/target/release/fl-server /src/target/release/fl \
    /usr/local/bin/
COPY deploy/docker/healthy.sh /usr/local/bin/ferrumlog-healthy

USER 10001:10001

# Inside a container the node has to listen on every interface to be
# reachable at all. Publish the ports with care: see the README.
ENV FERRUMLOG_DATA_DIR=/var/lib/ferrumlog \
    FERRUMLOG_LISTEN=0.0.0.0:7001 \
    FERRUMLOG_METRICS_LISTEN=0.0.0.0:9101

VOLUME /var/lib/ferrumlog
EXPOSE 7001 9101

HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=3 \
    CMD ["bash", "/usr/local/bin/ferrumlog-healthy"]

# The exec form makes fl-server process 1, so `docker stop` reaches it
# and it shuts down cleanly.
ENTRYPOINT ["fl-server"]
