FROM gradle:9.5.1-jdk25 AS build
USER root
WORKDIR /workspace
COPY build.gradle settings.gradle gradle.properties gradlew ./
COPY gradle gradle
COPY can-cache-agent/build.gradle can-cache-agent/build.gradle
COPY can-cache-application/build.gradle can-cache-application/build.gradle
COPY can-cache-integration-tests/build.gradle can-cache-integration-tests/build.gradle
COPY can-cache-performance-tests/build.gradle can-cache-performance-tests/build.gradle
COPY can-cache-performance-tests/src/main can-cache-performance-tests/src/main
RUN chmod +x gradlew && ./gradlew --no-daemon :can-cache-performance-tests:jar

FROM eclipse-temurin:25-jre
WORKDIR /results
COPY --from=build /workspace/can-cache-performance-tests/build/libs/can-cache-performance-test.jar /opt/performance.jar
ENTRYPOINT ["java", "-Xms64m", "-Xmx256m", "-jar", "/opt/performance.jar"]
