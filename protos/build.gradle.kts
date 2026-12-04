// Контракты protobuf платформы: proto/** и buf.yaml публикуются в Nexus одним jar (ADR-0024).
// Сгенерированного кода здесь нет: каждый язык генерирует свой (Go - в services/router-manager при сборке).
import java.io.File
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.zip.ZipInputStream

plugins {
    `java-library`
    `maven-publish`
}

// Версия контракта: несовместимое изменение (по buf breaking WIRE_JSON) - новая старшая версия.
// Выпущенную версию maven-releases перезаписать не даст.
group = "com.github.gluhov.iotplatform"
version = "1.1.0"
description = "Protobuf-контракты IoT Platform: proto/** и конфигурация buf"

// Имя jar совпадает с artifactId публикации
base.archivesName = "protos"

// В jar - сами .proto (под каталогом proto/, как в проекте) и buf.yaml: по ним потребитель и проверка совместимости
// восстанавливают модуль buf без исходников репозитория
tasks.jar {
    from(layout.projectDirectory.dir("proto")) { into("proto") }
    from(layout.projectDirectory.file("buf.yaml"))
}

// ---------------------------------------------------------------- Nexus
// Адрес Nexus приходит из gradle.properties (nexusUrl, переопределяется -PnexusUrl), учётная запись - из
// ORG_GRADLE_PROJECT_nexusUsername / ORG_GRADLE_PROJECT_nexusPassword, как у avros
val nexusUrl = providers.gradleProperty("nexusUrl")

// ---------------------------------------------------------------- Совместимость
// Новая версия сверяется с последним релизом в Nexus: buf lint (правила STANDARD из buf.yaml) и buf breaking
// (WIRE_JSON) против его .proto. Номер версии здесь не сравнивается: повторная публикация выпущенной версии
// запрещена в скрипте публикации (protos/scripts/container-publish.sh).
// Параметры для проверок без Nexus (protos/scripts/compat-test.sh):
//   -PprotosModuleDir   - каталог модуля (buf.yaml и proto/), который проверяется; по умолчанию - этот проект;
//   -PprotosBaselineDir - каталог модуля, с которым сверяется, вместо последнего релиза из Nexus.
val httpClient: HttpClient = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(5))
    .followRedirects(HttpClient.Redirect.NORMAL)
    .build()

fun httpGetBytes(url: String): HttpResponse<ByteArray> = try {
    val request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(60)).GET().build()
    httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray())
} catch (e: IOException) {
    throw GradleException("Nexus недоступен ($url): $e. Поднимите его: make nexus-up", e)
}

// Номер версии x.y.z для сравнения (суффикс -SNAPSHOT отбрасывается)
fun semver(v: String): KotlinVersion {
    val parts = v.removeSuffix("-SNAPSHOT").split('.').map { it.toInt() }
    return KotlinVersion(parts[0], parts[1], parts[2])
}

// Последний выпущенный релиз protos в maven-releases; null - выпущенных версий нет (первая публикация)
fun latestRelease(base: String): String? {
    val metadata = httpGetBytes("$base/maven-metadata.xml")
    return when (metadata.statusCode()) {
        200 -> Regex("<version>([^<]+)</version>").findAll(String(metadata.body()))
            .map { it.groupValues[1] }
            .filter { Regex("""\d+\.\d+\.\d+""").matches(it) }
            .maxWithOrNull(compareBy({ it.split('.')[0].toInt() }, { it.split('.')[1].toInt() }, { it.split('.')[2].toInt() }))
        404 -> null
        else -> throw GradleException("$base/maven-metadata.xml: HTTP ${metadata.statusCode()}")
    }
}

// Распаковка релиза в build/protos-previous: там buf.yaml и proto/, как в самом проекте
fun downloadPrevious(base: String, version: String, into: File): File {
    val jar = httpGetBytes("$base/$version/protos-$version.jar")
    if (jar.statusCode() != 200) throw GradleException("protos-$version.jar: HTTP ${jar.statusCode()}")
    into.deleteRecursively()
    into.mkdirs()
    val root = into.canonicalFile.toPath()
    ZipInputStream(jar.body().inputStream()).use { zip ->
        generateSequence { zip.nextEntry }.filter { !it.isDirectory }.forEach { entry ->
            val target = File(into, entry.name).canonicalFile
            if (!target.toPath().startsWith(root)) throw GradleException("protos-$version.jar: путь вне каталога: ${entry.name}")
            target.parentFile.mkdirs()
            target.writeBytes(zip.readBytes())
        }
    }
    return into
}

// Запуск buf в каталоге модуля; вывод (stdout и stderr) возвращается целиком
fun runBuf(module: File, vararg args: String): Pair<Int, String> {
    val process = try {
        ProcessBuilder(listOf("buf") + args).directory(module).redirectErrorStream(true).start()
    } catch (e: IOException) {
        throw GradleException("buf не найден в PATH: $e. Проверку выполняет контейнер protos-publish (make protos-check)", e)
    }
    val output = process.inputStream.bufferedReader().readText().trim()
    return process.waitFor() to output
}

val checkProtosCompatibility by tasks.registering {
    group = "verification"
    description = "Проверяет контракт protos: buf lint и buf breaking (WIRE_JSON) против последнего релиза в Nexus"
    // Результат зависит от содержимого Nexus и файлов контракта, поэтому задача выполняется при каждом запуске
    outputs.upToDateWhen { false }
    doLast {
        val module = File(providers.gradleProperty("protosModuleDir").orElse(projectDir.path).get())
        val baselineOverride = providers.gradleProperty("protosBaselineDir").orNull
        val previous: File? = if (baselineOverride != null) {
            File(baselineOverride)
        } else {
            val base = "${nexusUrl.get()}/repository/maven-releases/${project.group.toString().replace('.', '/')}/protos"
            latestRelease(base)?.let { version ->
                logger.lifecycle("Последний релиз protos в Nexus: $version")
                // Как у avros: версия ниже выпущенной не публикуется. Равная допускается - её повтор отсекает
                // скрипт публикации, а make protos-check остаётся рабочим после выпуска
                if (semver(project.version.toString()) < semver(version)) {
                    throw GradleException("Версия ${project.version} ниже последней выпущенной $version")
                }
                downloadPrevious(base, version, layout.buildDirectory.dir("protos-previous").get().asFile)
            }
        }

        val (lintCode, lintOut) = runBuf(module, "lint")
        if (lintCode != 0) throw GradleException("buf lint:\n$lintOut")
        logger.lifecycle("buf lint: замечаний нет")

        if (previous == null) {
            logger.lifecycle("Выпущенных версий protos нет: первая публикация, buf breaking пропущен")
            return@doLast
        }
        val (breakingCode, breakingOut) = runBuf(module, "breaking", "--against", previous.absolutePath)
        if (breakingCode != 0) throw GradleException("buf breaking против ${previous.name}:\n$breakingOut")
        logger.lifecycle("buf breaking против ${previous.name}: несовместимых изменений нет")
    }
}

// ---------------------------------------------------------------- Публикация
publishing {
    publications {
        create<MavenPublication>("protos") {
            artifactId = "protos"
            from(components["java"])
            pom {
                name = "IoT Platform protos"
                description = project.description
            }
        }
    }
    repositories {
        maven {
            // Имя nexus -> Gradle ищет свойства nexusUsername и nexusPassword
            name = "nexus"
            val repository = if (version.toString().endsWith("SNAPSHOT")) "maven-snapshots" else "maven-releases"
            url = uri("${nexusUrl.get()}/repository/$repository/")
            // Локальный Nexus работает по HTTP
            isAllowInsecureProtocol = true
            credentials(PasswordCredentials::class)
        }
    }
}

// В Nexus попадает только версия, прошедшая проверку совместимости с последним релизом, даже при прямом вызове publish
tasks.withType<PublishToMavenRepository>().configureEach {
    dependsOn(checkProtosCompatibility)
}
