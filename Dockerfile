# The build and the applications use one base image, so Docker keeps it once
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY gradlew ./
COPY gradle gradle
COPY docker docker
COPY shared shared
COPY services services
# One service after the other: the three builds would not fit beside each other in Docker's memory
RUN --mount=type=cache,target=/root/.gradle for s in orders-kotlin fulfilment-java notifications-mixed; do \
      ./gradlew -p services/$s bootJar --no-daemon --console=plain \
      && sh docker/layers.sh services/$s/build/libs/*-SNAPSHOT.jar /out/$s && rm -rf services/$s/build || exit 1; done

FROM eclipse-temurin:25-jdk AS orders-kotlin
WORKDIR /app
# The first layer is the same in every Spring demo
COPY --from=build /out/orders-kotlin/common/ lib/
COPY --from=build /out/orders-kotlin/kotlin/ lib/
COPY --from=build /out/orders-kotlin/own/ lib/
COPY --from=build /out/orders-kotlin/app.jar ./
ENTRYPOINT ["java", "-jar", "app.jar"]

FROM eclipse-temurin:25-jdk AS fulfilment-java
WORKDIR /app
# The first layer is the same in every Spring demo
COPY --from=build /out/fulfilment-java/common/ lib/
COPY --from=build /out/fulfilment-java/kotlin/ lib/
COPY --from=build /out/fulfilment-java/own/ lib/
COPY --from=build /out/fulfilment-java/app.jar ./
ENTRYPOINT ["java", "-jar", "app.jar"]

FROM eclipse-temurin:25-jdk AS notifications-mixed
WORKDIR /app
# The first layer is the same in every Spring demo
COPY --from=build /out/notifications-mixed/common/ lib/
COPY --from=build /out/notifications-mixed/kotlin/ lib/
COPY --from=build /out/notifications-mixed/own/ lib/
COPY --from=build /out/notifications-mixed/app.jar ./
ENTRYPOINT ["java", "-jar", "app.jar"]
