# syntax=docker/dockerfile:1.7
# One Dockerfile for every service; docker-compose passes MODULE as a build arg.

FROM maven:3.9-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /src
COPY . .
# Maven's local repo lives in a BuildKit cache, so dependencies download once and are shared
# across modules. "locked" serialises parallel builds so they don't corrupt it.
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -q -pl ${MODULE} -am package -DskipTests \
 && cp ${MODULE}/target/${MODULE}.jar /app.jar

FROM eclipse-temurin:21-jre
# curl is used by compose health checks; install it only if the base image lacks it.
RUN command -v curl >/dev/null || (apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*)
RUN useradd --system --uid 10001 app
WORKDIR /app
COPY --from=build /app.jar /app/app.jar
USER app
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/app.jar"]
