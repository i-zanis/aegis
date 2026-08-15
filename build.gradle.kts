plugins {
    id("java")
}

group = "org.aegis"
version = "1.0-SNAPSHOT"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(25))
    }
}

sourceSets {
    main {
        java {
            srcDir("build/generated-src/sbe/java")
        }
    }
}

tasks.withType<JavaCompile> {
    options.compilerArgs.add("--enable-preview")
}

tasks.withType<Test> {
    useJUnitPlatform()
    jvmArgs("--enable-preview")
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("uk.co.real-logic:sbe-all:1.33.0")
    implementation("org.agrona:agrona:1.21.1")
    implementation("io.grpc:grpc-netty-shaded:1.64.0")
    implementation("io.grpc:grpc-protobuf:1.64.0")
    implementation("io.grpc:grpc-stub:1.64.0")
    implementation("com.lmax:disruptor:4.0.0")
    testImplementation(platform("org.junit:junit-bom:6.0.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val generateSbe = tasks.register<JavaExec>("generateSbe") {
    mainClass.set("uk.co.real_logic.sbe.SbeTool")
    classpath = sourceSets["main"].compileClasspath
    args = listOf("src/main/resources/schema.xml")
    systemProperty("sbe.output.dir", "build/generated-src/sbe/java")
}

tasks.named("compileJava") {
    dependsOn(generateSbe)
}