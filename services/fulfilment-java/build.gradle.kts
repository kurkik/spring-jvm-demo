plugins {
    java
    id("org.springframework.boot") version "4.0.0"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "com.github.pakisan"
version = "0.0.1-SNAPSHOT"
description = "The fulfilment service"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    // Web: the Amazon SNS HTTP endpoint and the STOMP WebSocket endpoint
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-websocket")

    // Lombok
    compileOnly("org.projectlombok:lombok")
    annotationProcessor("org.projectlombok:lombok")

    // Apache Kafka
    implementation("org.springframework.boot:spring-boot-starter-kafka")

    // Apache Pulsar
    implementation("org.springframework.boot:spring-boot-starter-pulsar")

    // RabbitMQ
    implementation("org.springframework.boot:spring-boot-starter-amqp")

    // JMS (Apache ActiveMQ Artemis)
    implementation("org.springframework.boot:spring-boot-starter-artemis")

    // The shared Amazon SNS publisher, event types and topic names
    implementation("com.github.pakisan:messaging-sns")

    // Amazon SQS and SNS (Spring Cloud AWS; 4.x is the line built for Spring Boot 4)
    implementation("io.awspring.cloud:spring-cloud-aws-starter-sqs")
    implementation("io.awspring.cloud:spring-cloud-aws-starter-sns")

    // JSON
    implementation("com.fasterxml.jackson.core:jackson-databind:2.20.1")
}

dependencyManagement {
    imports {
        mavenBom("io.awspring.cloud:spring-cloud-aws-dependencies:4.0.2")
    }
}
