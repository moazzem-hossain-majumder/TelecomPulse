FROM golang:1.24.8-bookworm@sha256:4ed690d6649d63c312b99a6120025ec79ce3b542968a37da53d6236c7c61a848 AS build
WORKDIR /src
ARG MINIO_COMMIT=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
RUN curl -fsSL --retry 3 https://codeload.github.com/minio/minio/tar.gz/${MINIO_COMMIT} -o /tmp/minio.tar.gz \
    && tar -xzf /tmp/minio.tar.gz --strip-components=1 \
    && CGO_ENABLED=0 GOMAXPROCS=2 go build -p 2 -trimpath -o /out/minio .
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
COPY --from=build /out/minio /usr/local/bin/minio
ENTRYPOINT ["/usr/local/bin/minio"]
