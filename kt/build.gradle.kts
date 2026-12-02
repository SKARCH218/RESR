plugins {
    kotlin("jvm") version "2.1.0"
    application
}

group = "kr.zepick"
version = "0.1.0"

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    implementation("io.lettuce:lettuce-core:6.5.1.RELEASE")
    implementation("org.msgpack:jackson-dataformat-msgpack:0.9.8")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.18.2")
}

kotlin {
    jvmToolchain(21)
}

application {
    // ./gradlew run  -> runs the standard diamond-block scenario
    mainClass.set("kr.zepick.resr.examples.DiamondTestKt")
}
