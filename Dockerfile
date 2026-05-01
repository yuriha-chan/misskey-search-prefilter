FROM debian:bookworm-slim
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        procps \
        netcat-openbsd && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*
COPY target/release/index-server /usr/local/bin/index-server
COPY target/release/index-relay /usr/local/bin/index-relay
COPY run.sh /
RUN chmod +x /run.sh
CMD ["tail", "-f", "/dev/null"]
