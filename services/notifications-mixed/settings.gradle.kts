plugins {
    // Downloads JDK 25 when the machine has none.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "notifications-mixed"

includeBuild("../../shared/messaging-sns")
