# The Linux archives of a release as an image. Nothing else of SPT needs Docker.
# The context is the directory of the archives:
#   docker build --tag spt --file rust/Dockerfile DIRECTORY
FROM debian:bookworm-slim AS archive
ARG TARGETARCH
COPY spt-*-linux-${TARGETARCH}.gz /spt.gz
RUN gzip --decompress /spt.gz && chmod 755 /spt

FROM debian:bookworm-slim
# TLS needs the certificates, workers need ssh, and RDMA loads the other libraries.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
        ca-certificates ibverbs-providers libibverbs1 librdmacm1 openssh-client \
    && rm -rf /var/lib/apt/lists/*
COPY --from=archive /spt /usr/local/bin/spt
# Results go to a directory below this one.
WORKDIR /spt
ENTRYPOINT ["spt"]
