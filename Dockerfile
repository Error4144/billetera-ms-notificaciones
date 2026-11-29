FROM maven:3.9.16-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml ./
COPY src/ ./src/
COPY proto/ ./proto/
COPY contracts/ ./contracts/
RUN --mount=type=secret,id=maven_ca,required=false \
    if [ -f /run/secrets/maven_ca ]; then keytool -importcert -noprompt -alias local-maven-network-ca -cacerts -storepass changeit -file /run/secrets/maven_ca; fi \
    && mvn --batch-mode --no-transfer-progress -DskipTests package

FROM build AS test
CMD ["mvn", "--batch-mode", "--no-transfer-progress", "verify"]

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/ms-notificaciones-*.jar ./app.jar
USER 65532:65532
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
