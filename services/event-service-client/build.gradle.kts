import org.openapitools.generator.gradle.plugin.tasks.GenerateTask
import java.net.URI
import java.net.HttpURLConnection

plugins {
    `java-library`
    `maven-publish`
    id("org.openapi.generator") version "7.17.0"
}
group = "com.github.gluhov.iotplatform"
// Версия опубликованной библиотеки соответствует info.version OpenAPI.
version = "1.0.0"
description = "event-service-client: DTO и клиент из OpenAPI"
val nexusUrl = providers.gradleProperty("nexusUrl")
val contractFile = layout.projectDirectory.file("src/main/openapi/event-service.yaml")
java { toolchain { languageVersion = JavaLanguageVersion.of(25) }; withSourcesJar() }
repositories { mavenCentral() }
dependencies {
    api(platform("org.springframework.boot:spring-boot-dependencies:4.0.3"))
    api("org.springframework:spring-web")
    api("org.springframework:spring-context")
    api("io.swagger.core.v3:swagger-annotations-jakarta:2.2.30")
    api("jakarta.annotation:jakarta.annotation-api")
    api("jakarta.validation:jakarta.validation-api")
    api("com.fasterxml.jackson.core:jackson-annotations")
}

// Генератор spring-http-interface отключает Bean Validation, поэтому DTO генерируются отдельно.
fun generateContract(taskName: String, part: String, options: Map<String, String>) =
    tasks.register<GenerateTask>(taskName) {
        generatorName.set("spring")
        inputSpec.set(layout.projectDirectory.file("src/main/openapi/event-service.yaml").asFile.absolutePath)
        outputDir.set(layout.buildDirectory.dir("generated/$part").map { it.asFile.absolutePath })
        apiPackage.set("com.github.gluhov.iotplatform.eventservice.api")
        modelPackage.set("com.github.gluhov.iotplatform.eventservice.api.model")
        globalProperties.set(mapOf(part to ""))
        generateApiTests.set(false)
        generateModelTests.set(false)
        generateApiDocumentation.set(false)
        generateModelDocumentation.set(false)
        configOptions.set(mapOf("useJakartaEe" to "true", "openApiNullable" to "false", "useTags" to "true") + options)
    }

val generateModels = generateContract("generateModels", "models", mapOf("useBeanValidation" to "true"))
val generateApi = generateContract("generateApi", "apis", mapOf(
    "library" to "spring-http-interface", "annotationLibrary" to "none", "documentationProvider" to "none",
))
sourceSets.main {
    java.srcDir(layout.buildDirectory.dir("generated/models/src/main/java"))
    java.srcDir(layout.buildDirectory.dir("generated/apis/src/main/java"))
}
tasks.compileJava { dependsOn(generateModels, generateApi) }
tasks.named("sourcesJar") { dependsOn(generateModels, generateApi) }

// Проверяем согласованность версии контракта; не повышаем опубликованную версию автоматически.
val verifyContractVersion by tasks.registering {
    group = "verification"
    inputs.file(contractFile)
    doLast {
        val contractVersion = Regex("(?m)^  version:\\s*['\"]?([^'\"\\s]+)")
            .find(contractFile.asFile.readText())?.groupValues?.get(1)
            ?: throw GradleException("В ${contractFile.asFile.name} не найден info.version")
        check(contractVersion == project.version.toString()) {
            "Версия библиотеки ${project.version} расходится с info.version контракта $contractVersion"
        }
    }
}
tasks.compileJava { dependsOn(verifyContractVersion) }

publishing {
    publications {
        create<MavenPublication>("eventServiceClient") {
            artifactId = "event-service-client"
            from(components["java"])
            pom { name.set("event-service-client"); description.set(project.description) }
        }
    }
    repositories {
        maven {
            name = "nexus"
            url = uri("${nexusUrl.get()}/repository/maven-releases/")
            isAllowInsecureProtocol = true
            credentials(PasswordCredentials::class)
        }
    }
}

// Выпущенную версию не перезаписываем.
val checkVersionNotReleased by tasks.registering {
    group = "verification"
    outputs.upToDateWhen { false }
    doLast {
        val pom = "${nexusUrl.get()}/repository/maven-releases/com/github/gluhov/iotplatform/event-service-client/${project.version}/event-service-client-${project.version}.pom"
        val connection = URI.create(pom).toURL().openConnection() as HttpURLConnection
        connection.requestMethod = "HEAD"
        connection.connectTimeout = 5_000
        connection.readTimeout = 10_000
        try {
            when (connection.responseCode) {
                200 -> throw GradleException("Версия ${project.version} уже опубликована; перезапись запрещена")
                404 -> Unit
                else -> throw GradleException("$pom: HTTP ${connection.responseCode}")
            }
        } finally {
            connection.disconnect()
        }
    }
}
tasks.withType<PublishToMavenRepository>().configureEach { dependsOn(checkVersionNotReleased, verifyContractVersion) }
