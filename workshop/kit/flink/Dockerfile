# Flink for track 05.4: Apache Flink's image with Iceberg's Flink runtime, the Kafka SQL
# connector and Hadoop's shaded client (Iceberg reads and writes file:// paths through Hadoop's
# file system). Every jar is pinned by version and checked by its SHA-256 before it is kept.
# BUILD CONTEXT = this directory.
FROM docker.io/library/maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS fetch
WORKDIR /jars
ARG M=https://repo1.maven.org/maven2
RUN curl -fsSLO $M/org/apache/iceberg/iceberg-flink-runtime-1.20/1.12.0/iceberg-flink-runtime-1.20-1.12.0.jar \
 && curl -fsSLO $M/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
 && curl -fsSLO $M/org/apache/hadoop/hadoop-client-api/3.4.3/hadoop-client-api-3.4.3.jar \
 && curl -fsSLO $M/org/apache/hadoop/hadoop-client-runtime/3.4.3/hadoop-client-runtime-3.4.3.jar \
 && printf '%s\n' \
      "ee41221e55af021b61e485c2a22585bc8ada096c1cb81c470c832324fb0429f2  iceberg-flink-runtime-1.20-1.12.0.jar" \
      "b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e  flink-sql-connector-kafka-3.4.0-1.20.jar" \
      "6443332781f26a7199009d9517cd1eb013fbf54ca1c9759a2a9e487542b1d52a  hadoop-client-api-3.4.3.jar" \
      "bd20267b0555766ae84697dd888f074ca326d8e2ec3c0008928a6ac2966c67de  hadoop-client-runtime-3.4.3.jar" \
    | sha256sum -c -

FROM docker.io/library/flink:1.20.5-scala_2.12-java17@sha256:a8c0a2e94f655905ee995dac7b28df30641dbc00f7dee59fe0a8a2331392bab4
LABEL lab.versions="Flink 1.20.5, Iceberg 1.12.0, Kafka SQL connector 3.4.0"
COPY --from=fetch /jars/ /opt/flink/lib/
