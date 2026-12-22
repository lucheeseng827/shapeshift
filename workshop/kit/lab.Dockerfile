# The lab shell: shapeshift built with every feature the workshop uses, and the tools that check
# what it wrote. Every module's commands run here, on the kit's network, so the workshop is the
# same on Linux, macOS and Windows.
#
# BUILD CONTEXT = shapeshift's workspace root, where its `Cargo.toml` is (the root of the public
# repository; shapeshift is built from its sources):
#   docker compose -f workshop/kit/compose.yaml build lab      # run from the workspace root
#
# The released binary is the lean build (files in, tables out). The workshop also teaches the
# console (`serve`), pulled sources (`http`, `mysql`, `postgres`), object storage and REST
# catalogs (`object_store`) and zstd, so it builds them in.

FROM docker.io/library/rust:1-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS build
WORKDIR /src
# Only what the workspace builds from, so an edit to the workshop does not rebuild shapeshift.
COPY Cargo.toml Cargo.lock README.md LICENSE NOTICE ./
COPY docs/SPEC.md docs/MCP.md docs/
COPY shapeshift-core shapeshift-core
COPY shapeshift-json shapeshift-json
COPY shapeshift-parquet shapeshift-parquet
COPY shapeshift-iceberg shapeshift-iceberg
COPY shapeshift-objstore shapeshift-objstore
COPY shapeshift-serve shapeshift-serve
COPY shapeshift-source-http shapeshift-source-http
COPY shapeshift-source-mysql shapeshift-source-mysql
COPY shapeshift-source-postgres shapeshift-source-postgres
COPY shapeshift-mcp shapeshift-mcp
COPY shapeshift-kafka shapeshift-kafka
COPY shapeshift-source-kafka shapeshift-source-kafka
COPY shapeshift-source-log shapeshift-source-log
COPY shapeshift-transition shapeshift-transition
COPY shapeshift-cli shapeshift-cli
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p shapeshift-cli \
      --features "serve http mysql postgres kafka transition object_store zstd" \
 && cp target/release/shapeshift /usr/local/bin/shapeshift

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
# ca-certificates: an object_store build needs a CA store even for plain-http catalogs.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl jq procps python3 python3-venv postgresql-client default-mysql-client kcat \
 && rm -rf /var/lib/apt/lists/*
# DuckDB reads every table back. Its extensions are installed now, so the lab works offline.
# pytz: DuckDB's Python client needs it to return a TIMESTAMPTZ value (Spark and Flink write them).
RUN python3 -m venv /opt/duck \
 && /opt/duck/bin/pip install --no-cache-dir duckdb==2.0.0 pytz==2025.2 \
 && /opt/duck/bin/python -c "import duckdb; c = duckdb.connect(); [c.sql(f'INSTALL {e}') for e in ('iceberg', 'httpfs', 'avro')]"
ENV PATH=/opt/duck/bin:$PATH
# Track 06: git, kubectl for the kit's cluster, and Argo CD's command line (each checked against
# its published SHA-256). `argocd --core` talks to the cluster through kubectl's config: no login.
# TARGETARCH is set by BuildKit; a builder without it (the classic one) builds for its own arch.
ARG TARGETARCH
ARG KUBECTL_VERSION=v1.37.4
ARG ARGOCD_VERSION=v3.6.6
RUN apt-get update \
 && apt-get install -y --no-install-recommends git \
 && rm -rf /var/lib/apt/lists/* \
 && arch="${TARGETARCH:-$(dpkg --print-architecture)}" \
 && case "$arch" in \
      amd64) k=dbb78632a3ce9f64c5dbe98bf4200d3063ef67f806745cdf95caf0e1497f4ca8 \
             a=7d501846c7fadf6e2cd3d077fb522f5464f9000b795c0530a154ed080dba8a51 ;; \
      arm64) k=266da77a984d697e61062c7e37ddfee81b95804913ea7e564a9188a04784d871 \
             a=00f13d0d5d84b8c9652613573027a19f9034dc6a8fc98c8113df3d4919de7027 ;; \
      *) echo "no kubectl or argocd for $arch" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /usr/local/bin/kubectl "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/$arch/kubectl" \
 && echo "$k  /usr/local/bin/kubectl" | sha256sum -c - \
 && curl -fsSL -o /usr/local/bin/argocd "https://github.com/argoproj/argo-cd/releases/download/$ARGOCD_VERSION/argocd-linux-$arch" \
 && echo "$a  /usr/local/bin/argocd" | sha256sum -c - \
 && chmod +x /usr/local/bin/kubectl /usr/local/bin/argocd
# /lab is your machine's directory, owned by another user than the lab's: git may work in it.
RUN git config --system --add safe.directory '*'
COPY --from=build /usr/local/bin/shapeshift /usr/local/bin/shapeshift
COPY workshop/kit/duck /usr/local/bin/duck
COPY workshop/kit/toolbox /usr/local/bin/toolbox
RUN chmod +x /usr/local/bin/duck /usr/local/bin/toolbox
WORKDIR /lab
CMD ["bash"]
