# Spark for track 05.3: Apache Spark's image with Iceberg's Spark runtime, the jar pinned by
# version and checked by its SHA-256 before it is kept. BUILD CONTEXT = this directory.
FROM docker.io/library/maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS fetch
WORKDIR /jars
RUN curl -fsSLo iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
      https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
 && echo "3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82  iceberg-spark-runtime-4.1_2.13-1.12.0.jar" | sha256sum -c -

FROM docker.io/apache/spark:4.1.4-python3@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7
LABEL lab.versions="Spark 4.1.4, Iceberg 1.12.0"
COPY --from=fetch /jars/ /opt/spark/jars/
