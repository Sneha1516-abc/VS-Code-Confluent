FROM gradle:8.14-jdk21 AS builder

WORKDIR /app
COPY build.gradle settings.gradle ./
COPY src ./src

RUN gradle shadowJar --no-daemon

FROM eclipse-temurin:21-jre

WORKDIR /app
COPY --from=builder /app/build/libs/kafka-streams-simple-0.0.1.jar /app/
COPY config.properties /app/

CMD ["java", "-jar", "kafka-streams-simple-0.0.1.jar", "config.properties"]
