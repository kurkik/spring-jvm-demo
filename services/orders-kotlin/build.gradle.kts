plugins {
    kotlin("jvm") version "2.3.21"
    // Opens the classes Spring has to proxy
    kotlin("plugin.spring") version "2.3.21"
    // Adds the no-argument constructor some deserializers need
    kotlin("plugin.noarg") version "2.3.21"
    id("org.springframework.boot") version "4.0.0"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "com.github.pakisan"
version = "0.0.1-SNAPSHOT"
description = "The orders service"

// The Kotlin version of the plugins above, for the libraries the Spring Boot BOM manages
extra["kotlin.version"] = "2.3.21"

kotlin {
    jvmToolchain(25)
    compilerOptions {
        freeCompilerArgs.add("-Xjsr305=strict")
    }
}

noArg {
    annotation("com.github.pakisan.orders.messages.api.v1.dto.NoArg")
}

repositories {
    mavenCentral()
}

dependencies {
    // Web: the Amazon SNS HTTP endpoint and the STOMP WebSocket endpoint
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-websocket")

    implementation("org.jetbrains.kotlin:kotlin-reflect")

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
    implementation("tools.jackson.module:jackson-module-kotlin")
}

dependencyManagement {
    imports {
        mavenBom("io.awspring.cloud:spring-cloud-aws-dependencies:4.0.2")
    }
}
