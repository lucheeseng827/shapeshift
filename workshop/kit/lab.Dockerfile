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
COPY --from=build /usr/local/bin/shapeshift /usr/local/bin/shapeshift
COPY workshop/kit/duck /usr/local/bin/duck
RUN chmod +x /usr/local/bin/duck
WORKDIR /lab
CMD ["bash"]
