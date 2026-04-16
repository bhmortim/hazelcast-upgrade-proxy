# ---------- Build stage ----------
FROM gradle:8-jdk17 AS build

WORKDIR /project
COPY . .

RUN gradle :hup-core:shadowJar --no-daemon

# ---------- Run stage ----------
FROM eclipse-temurin:17-jre-jammy

LABEL maintainer="Hazelcast Upgrade Proxy"
LABEL description="Zero-downtime migration proxy for Hazelcast 3.11 to 5.x"

WORKDIR /app

COPY --from=build /project/hup-core/build/libs/hup-core-*.jar /app/hup-core.jar

# Proxy protocol port, Admin API port, Metrics port
EXPOSE 5701 8080 9090

ENTRYPOINT ["java", "-jar", "/app/hup-core.jar"]
