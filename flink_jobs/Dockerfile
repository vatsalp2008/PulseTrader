# syntax=docker/dockerfile:1
# Build context is the repo root, because the Avro schemas live there.
#   --target test      runs the Java tests (no local JDK or Maven needed)
#   --target cluster   Flink JobManager / TaskManager
#   --target jobs      one-shot container that deploys the jobs to the cluster

FROM maven:3.9-eclipse-temurin-17 AS source
WORKDIR /src/flink_jobs
COPY schemas /src/schemas
COPY flink_jobs/pom.xml ./
COPY flink_jobs/src ./src

FROM source AS test
RUN --mount=type=cache,target=/root/.m2 mvn -q -B test

FROM source AS build
RUN --mount=type=cache,target=/root/.m2 mvn -q -B package -DskipTests

# Keep the version in step with pom.xml.
FROM flink:1.20.6-scala_2.12-java17 AS cluster
# Checkpoints and savepoints; a volume mounted here inherits this ownership.
RUN mkdir -p /flink-state && chown flink:flink /flink-state

FROM cluster AS jobs
COPY --from=build /src/flink_jobs/target/pulsetrader-flink-jobs.jar /opt/pulsetrader/jobs.jar
COPY --chmod=755 flink_jobs/deploy.sh /opt/pulsetrader/deploy.sh
ENTRYPOINT ["/opt/pulsetrader/deploy.sh"]
