FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY docker-maven-settings.xml .
COPY src src
RUN mvn -B -ntp -s docker-maven-settings.xml package dependency:copy-dependencies \
    || mvn -B -ntp package dependency:copy-dependencies

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/classes ./classes
COPY --from=build /app/target/dependency ./lib
ENTRYPOINT ["java", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", "/app/classes:/app/lib/*", "lab.Main"]
CMD ["streams"]
