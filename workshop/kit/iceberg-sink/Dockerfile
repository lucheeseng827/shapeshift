# Kafka Connect with the Apache Iceberg sink, for track 05.2: the kit's Debezium Connect image (the
# same as the `connect` service's) with the sink added as a plugin. Apache publishes the sink's
# jars on Maven Central, not its plugin archive, so pom.xml resolves them; every jar resolved must
# be in plugin.sha256, with that checksum, and nothing else may be. BUILD CONTEXT = this directory.
FROM docker.io/library/maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS fetch
WORKDIR /src
COPY pom.xml plugin.sha256 ./
RUN mvn -B -q -C dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/plugin \
      -DexcludeGroupIds=org.apache.kafka,org.slf4j
RUN cd /plugin && sha256sum -c --quiet /src/plugin.sha256 \
 && if [ "$(ls | wc -l)" != "$(wc -l < /src/plugin.sha256)" ]; then \
      echo "the plugin has jars plugin.sha256 does not list" >&2; exit 1; fi

FROM quay.io/debezium/connect:3.0.8.Final@sha256:15bf1198757acca522d3e498decbbf7a3a1e20cbf353750fdc28fe18fec4b39d
LABEL lab.versions="Kafka Connect (Debezium 3.0.8 image), Iceberg sink 1.12.0"
COPY --from=fetch /plugin/ /kafka/connect/iceberg-sink/
