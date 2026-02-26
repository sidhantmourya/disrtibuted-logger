FROM eclipse-temurin:21-jdk-alpine
VOLUME /tmp
COPY target/order-service-1.0.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
