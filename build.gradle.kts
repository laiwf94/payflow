import net.ltgt.gradle.errorprone.errorprone
import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    java
    jacoco
    id("org.springframework.boot") version "4.1.1"
    id("com.diffplug.spotless") version "8.9.0"
    id("net.ltgt.errorprone") version "5.1.1"
}

group = "io.github.laiwf94"
// Release builds pass -PreleaseVersion=X.Y.Z, taken from the git tag by .github/workflows/release.yml.
version = providers.gradleProperty("releaseVersion").getOrElse("0.2.0-SNAPSHOT")

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencyLocking {
    lockAllConfigurations()
}

dependencies {
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-restclient")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    implementation("org.flywaydb:flyway-database-postgresql")
    // The WAL relay streams through the driver's replication API.
    implementation("org.postgresql:postgresql")

    // Security patches newer than the ones Spring Boot 4.1.1 manages. Each is a patch release of
    // the line Boot already uses; osv-scanner in CI fails if one of these falls behind again.
    constraints {
        listOf(
            "tools.jackson.core:jackson-core:3.1.7",
            "tools.jackson.core:jackson-databind:3.1.7",
            "org.apache.tomcat.embed:tomcat-embed-core:11.0.30",
            "org.apache.tomcat.embed:tomcat-embed-el:11.0.30",
            "org.apache.tomcat.embed:tomcat-embed-websocket:11.0.30",
            "org.postgresql:postgresql:42.7.14",
            "at.yawk.lz4:lz4-java:1.11.4",
            "org.xerial.snappy:snappy-java:1.1.10.9",
            "org.apache.kafka:kafka-clients:4.2.2",
        ).forEach { implementation(it) }
        // Error Prone's own Guava runs inside javac; patched the same way.
        errorprone("com.google.guava:guava:33.7.2-jre")
    }

    errorprone("com.google.errorprone:error_prone_core:2.50.0")

    testImplementation(platform(SpringBootPlugin.BOM_COORDINATES))
    testImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
    testImplementation("org.springframework.boot:spring-boot-micrometer-metrics-test")
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    testImplementation("org.awaitility:awaitility")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.testcontainers:testcontainers-redpanda")
    testImplementation("net.jqwik:jqwik:1.10.2")
    // LogScanListener is a launcher TestExecutionListener.
    testImplementation("org.junit.platform:junit-platform-launcher")
}

springBoot {
    // META-INF/build-info.properties, for the version in /livez and the startup log. No build
    // time, so the jar is the same for the same source and version.
    buildInfo {
        excludes = setOf("time")
    }
}

// One name for every version, so scripts, the Dockerfile and the docs need not track it; the
// release workflow renames the asset to payflow-X.Y.Z.jar.
tasks.bootJar {
    archiveFileName = "payflow.jar"
}

// MixedVersionUpgradeTest runs the previous release's jar beside this build's. The previous release
// is the newest vX.Y.Z tag before this commit, or the parent commit while there is none: the same
// choice deploy/upgrade/previous-release.sh makes. It is built from source in a git worktree,
// once per commit (build/previous/commit names the one in build/previous/payflow.jar), so the
// check needs the full history, as CI's checkout has.
val previousBootJar = tasks.register("previousBootJar") {
    description = "Builds the previous release's jar for the mixed-version test."
    val root = layout.projectDirectory.asFile
    val dir = layout.buildDirectory.dir("previous").get().asFile
    outputs.dir(dir)
    outputs.upToDateWhen { false }
    doLast {
        fun run(vararg cmd: String, cwd: File = root): String {
            val p = ProcessBuilder(*cmd).directory(cwd).redirectErrorStream(true).start()
            val out = p.inputStream.bufferedReader().readText()
            if (p.waitFor() != 0) {
                throw GradleException("${cmd.joinToString(" ")} failed:\n$out")
            }
            return out.trim()
        }
        val parent = run("git", "rev-parse", "--verify", "HEAD^")
        val tag = run("git", "tag", "--merged", parent, "--list", "v*", "--sort=-v:refname")
            .lines().firstOrNull { it.matches(Regex("v\\d+\\.\\d+\\.\\d+")) }
        val commit = run("git", "rev-parse", "${tag ?: parent}^{commit}")
        val marker = File(dir, "commit")
        val jar = File(dir, "payflow.jar")
        if (jar.isFile && marker.isFile && marker.readText().trim() == commit) {
            logger.lifecycle("previous release: ${tag ?: "parent commit"} $commit, already built")
            return@doLast
        }
        logger.lifecycle("previous release: ${tag ?: "parent commit"} $commit, building it")
        dir.mkdirs()
        marker.delete()
        val src = File(dir, "src")
        if (src.exists()) {
            run("git", "worktree", "remove", "--force", src.absolutePath)
        }
        run("git", "worktree", "prune")
        run("git", "worktree", "add", "--detach", src.absolutePath, commit)
        try {
            run(File(src, "gradlew").absolutePath, "--no-daemon", "-q", "bootJar", cwd = src)
            File(src, "build/libs/payflow.jar").copyTo(jar, overwrite = true)
        } finally {
            run("git", "worktree", "remove", "--force", src.absolutePath)
        }
        marker.writeText(commit + "\n")
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-parameters", "-Xlint:all,-processing", "-Werror"))
    options.errorprone {
        disableWarningsInGeneratedCode = true
        allErrorsAsWarnings = false
    }
}

tasks.test {
    useJUnitPlatform()
    // ProcessCrashRecoveryTest runs the real jar in a child JVM and kills it.
    dependsOn(tasks.bootJar)
    systemProperty("payflow.bootJar", tasks.bootJar.get().archiveFile.get().asFile.absolutePath)
    // MixedVersionUpgradeTest runs the previous release's jar beside this one. A run filtered to
    // other tests (the nightly chaos run, on a shallow checkout) doesn't build it.
    val selected = gradle.startParameter.taskRequests.flatMap { it.args }
    if ("--tests" !in selected || selected.any { "MixedVersion" in it }) {
        dependsOn(previousBootJar)
    }
    systemProperty("payflow.previousJar", layout.buildDirectory.file("previous/payflow.jar").get().asFile.absolutePath)
    // What build-info, /livez and the startup log must report.
    systemProperty("payflow.version", version.toString())
    // The nightly workflow runs the chaos property for longer: -PchaosTries=10000.
    providers.gradleProperty("chaosTries").orNull?.let { systemProperty("payflow.chaos.tries", it) }
    // WebhookGuideTest runs the examples in the receiver's guide, so editing it reruns the tests.
    inputs.file("docs/webhooks.md")
    // MonitoringContractTest checks the alert rules, the dashboard, the runbook and the compose
    // profile.
    inputs.dir("monitoring")
    inputs.file("docs/runbook.md")
    inputs.file("docker-compose.yml")
    inputs.file(".github/workflows/ci.yml")
    // KubernetesManifestsTest checks the manifests against the service they deploy.
    inputs.dir("deploy")
    maxHeapSize = "1g"
    // LogScanListener reads every log line the suite writes and reports any personal value or key
    // material it finds there, one report per test JVM; a leak, or no report at all, fails the task.
    val logScan = layout.buildDirectory.dir("log-scan")
    outputs.dir(logScan)
    doFirst { logScan.get().asFile.deleteRecursively() }
    // EventContractListener holds every event the suite writes to its schema in static/events and
    // reports the types no test produced; a violation fails the task, and so does an unseen type
    // when the whole suite ran (not with --tests).
    val eventContract = layout.buildDirectory.dir("event-contract")
    val wholeSuite = gradle.startParameter.taskRequests.none { "--tests" in it.args }
    outputs.dir(eventContract)
    doFirst { eventContract.get().asFile.deleteRecursively() }
    doLast {
        val reports = eventContract.get().asFile.listFiles { f -> f.name.endsWith(".txt") }.orEmpty()
        if (reports.isEmpty()) {
            throw GradleException("the event contract wrote no report: is EventContractListener registered?")
        }
        val failing = reports.filter { r ->
            val lines = r.readLines()
            lines.none { it == "violations: 0" } || (wholeSuite && lines.none { it.startsWith("unseen: 0 ") })
        }
        if (failing.isNotEmpty()) {
            throw GradleException(
                "events don't follow their schemas, or a type was never produced:\n" +
                    failing.joinToString("\n") { it.readText() },
            )
        }
        reports.forEach { r -> logger.lifecycle("event contract: " + r.readLines().take(4).joinToString(", ")) }
    }
    doLast {
        val reports = logScan.get().asFile.listFiles { f -> f.name.endsWith(".txt") }.orEmpty()
        if (reports.isEmpty()) {
            throw GradleException("the log scan wrote no report: is LogScanListener registered?")
        }
        val leaky = reports.filter { r -> r.readLines().none { it == "leaks: 0" } }
        if (leaky.isNotEmpty()) {
            throw GradleException(
                "the log scan found personal values or key material in the logs:\n" +
                    leaky.joinToString("\n") { it.readText() },
            )
        }
        reports.forEach { r -> logger.lifecycle("log scan: " + r.readLines().take(6).joinToString(", ")) }
    }
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
    finalizedBy(tasks.jacocoTestReport)
}

jacoco {
    toolVersion = "0.8.15"
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required = true
        html.required = true
    }
}

tasks.jacocoTestCoverageVerification {
    dependsOn(tasks.test)
    violationRules {
        rule {
            limit {
                counter = "LINE"
                minimum = "0.90".toBigDecimal()
            }
        }
    }
}

tasks.check {
    dependsOn(tasks.jacocoTestCoverageVerification)
}

spotless {
    java {
        googleJavaFormat("1.36.1")
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
    }
    kotlinGradle {
        target("*.gradle.kts")
        trimTrailingWhitespace()
        endWithNewline()
    }
}
