plugins {
    kotlin("jvm") version "2.1.20"
    // Makes Spring-annotated classes open (Kotlin classes are final by default)
    kotlin("plugin.spring") version "2.1.20"
    id("org.springframework.boot") version "3.4.5"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "com.example"
version = "0.1.0-SNAPSHOT"

kotlin {
    jvmToolchain(21)
    compilerOptions {
        freeCompilerArgs.addAll("-Xjsr305=strict")
    }
}

repositories {
    mavenCentral()
}

// Bump to the latest 1.x release from https://github.com/temporalio/sdk-java/releases
val temporalVersion = "1.29.0"

dependencies {
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    // Lets Jackson (and therefore Temporal's data converter) (de)serialise Kotlin data classes
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin")

    // Temporal Java SDK: client, worker, workflow + activity APIs (works natively from Kotlin)
    implementation("io.temporal:temporal-sdk:$temporalVersion")

    // In-memory Temporal server with time skipping + WorkflowReplayer
    testImplementation("io.temporal:temporal-testing:$temporalVersion")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<Test> {
    useJUnitPlatform()
    testLogging { events("passed", "failed", "skipped") }
}
