plugins {
    `java-library`
    id("io.spring.dependency-management") version "1.1.7"
}

group = "com.github.pakisan"
version = "0.0.1-SNAPSHOT"
description = "Amazon SNS publisher, event types and topic names shared by the services"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    api("io.awspring.cloud:spring-cloud-aws-starter-sns")
}

dependencyManagement {
    imports {
        mavenBom("org.springframework.boot:spring-boot-dependencies:4.0.0")
        mavenBom("io.awspring.cloud:spring-cloud-aws-dependencies:4.0.2")
    }
}
