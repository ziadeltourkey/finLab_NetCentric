FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build

COPY pom.xml .
COPY weather-station/pom.xml weather-station/pom.xml
COPY central-station/pom.xml central-station/pom.xml

COPY weather-station/src weather-station/src
COPY central-station/src central-station/src

RUN mvn -q -Dmaven.compiler.release=21 -pl weather-station -am clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

COPY --from=build /build/weather-station/target/weather-station.jar app.jar

ENV STATION_ID=1 \
    KAFKA_BOOTSTRAP=kafka:9092 \
    KAFKA_TOPIC=weather-readings \
    EMIT_INTERVAL_MS=1000

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
