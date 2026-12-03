import com.github.spotbugs.snom.Confidence
import com.github.spotbugs.snom.Effort

plugins {
    `java-library`
    checkstyle
    jacoco
    id("com.github.spotbugs") version "6.0.26"
}

group = "dev.rpc"
version = "0.4.0-SNAPSHOT"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
    withSourcesJar()
}

repositories {
    mavenCentral()
    // Only resilience-traffic-control comes from JitPack, which builds it from GitHub at the pinned commit.
    maven("https://jitpack.io") {
        content {
            includeGroup("com.github.JavidanAlizada")
        }
    }
}

// Compiled against main but left out of the jar. Run it with ./gradlew demo.
sourceSets {
    create("demo") {
        compileClasspath += sourceSets.main.get().output
        runtimeClasspath += sourceSets.main.get().output
    }
}
configurations["demoImplementation"].extendsFrom(configurations["api"], configurations["implementation"])

dependencies {
    // Retry, circuit breaker, rate limiter and backoff (Project 02). api, not implementation: its types are part of
    // this library's API (RpcClient.Builder.breakers, the resilience interceptors).
    api("com.github.JavidanAlizada:resilience-traffic-control:c456a76d98")

    testImplementation(platform("org.junit:junit-bom:5.11.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    maxHeapSize = "1g"
}

jacoco {
    toolVersion = "0.8.12"
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required.set(true)
        html.required.set(true)
    }
}

// Per package, so a well-tested one can't hide an untested one. Each minimum sits a little under what the suite reaches.
tasks.jacocoTestCoverageVerification {
    dependsOn(tasks.test)
    violationRules {
        mapOf(
            "dev.rpc.protocol" to "0.94",
            "dev.rpc.serialization" to "0.94",
            "dev.rpc.transport" to "0.82",
            "dev.rpc.core" to "0.84",
            "dev.rpc.resilience" to "0.95",
        ).forEach { (name, lines) ->
            rule {
                element = "PACKAGE"
                includes = listOf(name)
                limit {
                    counter = "LINE"
                    minimum = lines.toBigDecimal()
                }
            }
        }
    }
}

tasks.register<JavaExec>("demo") {
    group = "application"
    description = "Runs the demo: three local servers, one of them slow."
    classpath = sourceSets["demo"].runtimeClasspath
    mainClass = "dev.rpc.demo.Demo"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
}

checkstyle {
    toolVersion = "10.20.2"
    configFile = file("config/checkstyle/checkstyle.xml")
    isIgnoreFailures = false
    maxWarnings = 0
}

spotbugs {
    toolVersion.set("4.8.6")
    effort.set(Effort.MAX)
    reportLevel.set(Confidence.MEDIUM)
    excludeFilter.set(file("config/spotbugs/exclude.xml"))
}

tasks.spotbugsMain {
    reports.create("html") {
        required.set(true)
    }
}

tasks.spotbugsTest {
    reports.create("html") {
        required.set(true)
    }
}

tasks.named("check") {
    dependsOn(tasks.jacocoTestReport, tasks.jacocoTestCoverageVerification)
}
