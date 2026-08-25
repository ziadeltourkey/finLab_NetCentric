FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build

COPY pom.xml .
COPY weather-station/pom.xml weather-station/pom.xml
COPY central-station/pom.xml central-station/pom.xml

COPY weather-station/src weather-station/src
COPY central-station/src central-station/src

RUN mvn -q -Dmaven.compiler.release=21 -pl central-station -am clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

COPY --from=build /build/central-station/target/central-station.jar app.jar

ENV KAFKA_BOOTSTRAP=kafka:9092 \
    INPUT_TOPIC=weather-readings \
    ALERT_TOPIC=raining-alerts \
    DB_URL=jdbc:postgresql://postgres:5432/weatherdb \
    DB_USER=weather \
    DB_PASSWORD=weatherpass \
    BATCH_SIZE=5000 \
    BATCH_FLUSH_MS=10000

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
