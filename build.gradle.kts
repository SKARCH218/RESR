plugins {
    kotlin("jvm") version "2.1.0"
    id("com.gradleup.shadow") version "8.3.5"
}

group = "kr.zepick"
version = "0.1.0"

repositories {
    mavenCentral()
    maven("https://repo.papermc.io/repository/maven-public/")
}

dependencies {
    compileOnly("io.papermc.paper:paper-api:1.21.4-R0.1-SNAPSHOT")

    implementation("io.lettuce:lettuce-core:6.5.1.RELEASE")
    implementation("org.msgpack:jackson-dataformat-msgpack:0.9.8")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.18.2")

    testImplementation(kotlin("test"))
}

kotlin {
    jvmToolchain(21)
}

tasks {
    test {
        useJUnitPlatform()
    }

    processResources {
        val props = mapOf("version" to project.version)
        inputs.properties(props)
        filesMatching("plugin.yml") { expand(props) }
    }

    jar {
        // Only the shaded jar is a usable plugin.
        archiveClassifier.set("thin")
    }

    shadowJar {
        archiveFileName.set("RESR-Plugin.jar")
        mergeServiceFiles()

        // Paper's plugin class loader is parent-first, so anything the server also ships
        // (netty) or that other plugins commonly bundle must live under our own namespace.
        val base = "kr.zepick.resr.libs"
        relocate("io.lettuce", "$base.lettuce")
        relocate("org.msgpack", "$base.msgpack")
        relocate("com.fasterxml.jackson", "$base.jackson")
        relocate("io.netty", "$base.netty")
        relocate("reactor", "$base.reactor")
        relocate("org.reactivestreams", "$base.reactivestreams")
    }

    build {
        dependsOn(shadowJar)
    }
}
