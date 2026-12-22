plugins {
    java
    jacoco
    id("org.springframework.boot") version "4.0.3"
    id("io.spring.dependency-management") version "1.1.7"
    id("org.openapi.generator") version "7.17.0"
}

group = "com.github.gluhov.iotplatform"
version = "1.0.0"
description = "event-service: чтение и публикация событий устройств"

java { toolchain { languageVersion = JavaLanguageVersion.of(25) } }

val confluentVersion = "8.2.4"
val avrosVersion = "1.6.0"

repositories {
    exclusiveContent {
        forRepository {
            maven {
                name = "nexus"
                url = uri("${providers.gradleProperty("nexusUrl").get()}/repository/maven-public/")
                isAllowInsecureProtocol = true
            }
        }
        filter { includeGroup("com.github.gluhov.iotplatform") }
    }
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
}

// ClickHouse и Kafka предоставляют один API LZ4 через разные артефакты.
configurations.configureEach {
    resolutionStrategy.capabilitiesResolution.withCapability("org.lz4:lz4-java") {
        selectHighestVersion()
    }
}

val generatedDir = layout.buildDirectory.dir("generated/openapi")
openApiGenerate {
    generatorName.set("spring")
    inputSpec.set(project(":services:event-service-client").layout.projectDirectory
        .file("src/main/openapi/event-service.yaml").asFile.absolutePath)
    outputDir.set(generatedDir.map { it.asFile.absolutePath })
    apiPackage.set("com.github.gluhov.iotplatform.eventservice.api")
    modelPackage.set("com.github.gluhov.iotplatform.eventservice.api.model")
    configOptions.set(mapOf(
        "interfaceOnly" to "true", "useTags" to "true", "skipDefaultInterface" to "true",
        "useSpringBoot3" to "true", "useJakartaEe" to "true", "useBeanValidation" to "true",
        "openApiNullable" to "false", "documentationProvider" to "none",
    ))
}
sourceSets.main { java.srcDir(generatedDir.map { it.dir("src/main/java") }) }
tasks.compileJava { dependsOn(tasks.openApiGenerate) }

dependencies {
    implementation("io.swagger.core.v3:swagger-annotations-jakarta:2.2.30")
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-security")
    implementation("org.springframework.boot:spring-boot-starter-oauth2-resource-server")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("com.github.gluhov.iotplatform:avros:$avrosVersion")
    implementation("io.confluent:kafka-avro-serializer:$confluentVersion")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
    runtimeOnly("org.postgresql:postgresql")
    implementation("com.clickhouse:clickhouse-jdbc:0.9.9")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("io.confluent:kafka-avro-serializer:$confluentVersion")
    testImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-clickhouse")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
tasks.test {
    useJUnitPlatform()
    exclude("**/It*Test.class")
}
val integrationTest by tasks.registering(Test::class) {
    useJUnitPlatform()
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    include("**/It*Test.class")
    shouldRunAfter(tasks.test)
}
jacoco { toolVersion = "0.8.14" }

val coverageExcludes = listOf(
    "com/github/gluhov/iotplatform/eventservice/api/**",
)

fun JacocoReportBase.configureCoverageInputs() {
    executionData.setFrom(fileTree(layout.buildDirectory) { include("jacoco/*.exec") })
    sourceDirectories.setFrom(files("src/main/java"))
    classDirectories.setFrom(sourceSets["main"].output.classesDirs.asFileTree.matching {
        exclude(coverageExcludes)
    })
}

tasks.jacocoTestReport {
    dependsOn(tasks.test, integrationTest)
    configureCoverageInputs()
    reports {
        xml.required = true
        html.required = true
    }
}

tasks.jacocoTestCoverageVerification {
    dependsOn(tasks.test, integrationTest)
    configureCoverageInputs()
    violationRules {
        rule {
            limit {
                counter = "LINE"
                value = "COVEREDRATIO"
                minimum = "0.70".toBigDecimal()
            }
        }
    }
}

tasks.check {
    dependsOn(integrationTest, tasks.jacocoTestCoverageVerification, tasks.bootJar)
    finalizedBy(tasks.jacocoTestReport)
}
tasks.bootJar { archiveFileName = "event-service.jar" }
tasks.jar { enabled = false }
