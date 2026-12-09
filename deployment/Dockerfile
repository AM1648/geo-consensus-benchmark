FROM eclipse-temurin:21-jre-noble@sha256:d8c4be3c3bfbb003cf84ce7ad32dd73533cee8f21bd8a0a1f9a38eaddcdfd443
ARG BUILD_COMMIT=unknown
LABEL org.opencontainers.image.revision=$BUILD_COMMIT
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 iputils-ping util-linux \
    && rm -rf /var/lib/apt/lists/*
COPY applications/node/build/install/node /opt/geo/node
COPY applications/client/build/install/client /opt/geo/client
COPY --chmod=755 deployment/start-node.sh /opt/geo/start-node
