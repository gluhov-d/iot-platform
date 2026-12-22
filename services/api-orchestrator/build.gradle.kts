plugins {
    java
    jacoco
    id("org.openapi.generator") version "7.17.0"
    id("org.springframework.boot") version "4.0.3"
    id("io.spring.dependency-management") version "1.1.7"
    id("com.google.protobuf") version "0.10.0"
}
group = "com.github.gluhov.iotplatform"
version = "1.0.0"
description = "api-orchestrator: WebFlux API и оркестрация"
java { toolchain { languageVersion = JavaLanguageVersion.of(25) } }
val routerProtoArtifact = configurations.create("routerProtoArtifact")
val extractedRouterProto = layout.buildDirectory.dir("extracted/router-proto")
val extractRouterProto by tasks.registering(Sync::class) {
    from({ zipTree(routerProtoArtifact.singleFile) }) {
        include("proto/iotplatform/router/v1/router_manager.proto")
    }
    into(extractedRouterProto)
}
sourceSets.main { proto.srcDir(extractRouterProto) }
protobuf {
    protoc { artifact = "com.google.protobuf:protoc:3.25.9" }
    plugins {
        create("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:1.85.0" }
    }
    generateProtoTasks {
        all().configureEach { plugins { create("grpc") } }
    }
}
val generatedDir = layout.buildDirectory.dir("generated/openapi")
openApiGenerate {
    generatorName.set("spring")
    inputSpec.set(layout.projectDirectory.file("src/main/openapi/api-orchestrator.yaml").asFile.absolutePath)
    outputDir.set(generatedDir.map { it.asFile.absolutePath })
    apiPackage.set("com.github.gluhov.iotplatform.orchestrator.api")
    modelPackage.set("com.github.gluhov.iotplatform.orchestrator.api.model")
    configOptions.set(mapOf(
        "interfaceOnly" to "true", "reactive" to "true", "useTags" to "true",
        "skipDefaultInterface" to "true", "useSpringBoot3" to "true", "useJakartaEe" to "true",
        "useBeanValidation" to "true", "openApiNullable" to "false", "documentationProvider" to "none",
    ))
}
sourceSets.main { java.srcDir(generatedDir.map { it.dir("src/main/java") }) }
tasks.compileJava { dependsOn(tasks.openApiGenerate) }
repositories {
    exclusiveContent {
        forRepository { maven { name = "nexus"; url = uri("${providers.gradleProperty("nexusUrl").get()}/repository/maven-public/"); isAllowInsecureProtocol = true } }
        filter { includeGroup("com.github.gluhov.iotplatform") }
    }
    mavenCentral()
}
dependencies {
    add(routerProtoArtifact.name, "com.github.gluhov.iotplatform:protos:1.2.0")
    implementation("io.swagger.core.v3:swagger-annotations-jakarta:2.2.30")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("com.github.gluhov.iotplatform:event-service-client:1.0.0")
    implementation("com.github.gluhov.iotplatform:device-service-client:1.1.0")
    implementation("org.springframework.boot:spring-boot-starter-webflux")
    implementation("org.springframework.boot:spring-boot-starter-webclient")
    implementation("org.springframework.boot:spring-boot-starter-security")
    implementation("org.springframework.boot:spring-boot-starter-oauth2-resource-server")
    implementation("org.springframework.boot:spring-boot-starter-data-redis-reactive")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
    implementation("org.axonframework.extensions.spring:axon-spring-boot-starter:5.0.3")
    implementation("io.github.resilience4j:resilience4j-spring-boot4:2.4.0")
    implementation("io.github.resilience4j:resilience4j-reactor:2.4.0")
    implementation("io.grpc:grpc-netty-shaded")
    implementation("io.grpc:grpc-protobuf")
    implementation("io.grpc:grpc-stub")
    implementation("com.google.api.grpc:proto-google-common-protos:2.84.0")
    implementation("org.postgresql:postgresql")
    testImplementation("com.tngtech.archunit:archunit-junit5:1.4.1")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-starter-webflux-test")
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
tasks.test {
    useJUnitPlatform()
    exclude("**/It*Test.class")
}
val integrationTest by tasks.registering(Test::class) {
    useJUnitPlatform()
    inputs.file(rootProject.file("infrastructure/config/keycloak/iot-platform-realm.json"))
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    include("**/It*Test.class")
    systemProperty("worker.cp", classpath.asPath)
    shouldRunAfter(tasks.test)
}
jacoco { toolVersion = "0.8.14" }

fun JacocoReportBase.configureCoverageInputs() {
    executionData.setFrom(fileTree(layout.buildDirectory) { include("jacoco/test.exec", "jacoco/integrationTest.exec") })
    sourceDirectories.setFrom(files("src/main/java"))
    classDirectories.setFrom(sourceSets.main.get().output.classesDirs.asFileTree.matching {
        exclude("com/github/gluhov/iotplatform/orchestrator/api/**")
        // Клиент и сообщения, сгенерированные protoc из артефакта protos.
        exclude("com/github/gluhov/iotplatform/router/v1/**")
    })
}

tasks.jacocoTestReport {
    dependsOn(tasks.test, integrationTest)
    configureCoverageInputs()
    reports { xml.required = true; html.required = true }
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
    dependsOn(tasks.bootJar, tasks.jacocoTestCoverageVerification)
    finalizedBy(tasks.jacocoTestReport)
}
tasks.bootJar { archiveFileName = "api-orchestrator.jar" }
tasks.jar { enabled = false }
