plugins {
    `java-library`
    id("com.vanniktech.maven.publish")
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

tasks.compileJava {
    options.release = 8
}

dependencies {
    compileOnly("org.jspecify:jspecify:1.0.1")

    compileOnly("io.netty:netty-all:4.2.22.Final")
    testImplementation("io.netty:netty-all:4.2.22.Final")

    api(project(":kcp"))

    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<Test> {
    useJUnitPlatform()
}

mavenPublishing {
    coordinates("io.github.takwolf.netty", "netty-kcp", "0.0.0")

    pom {
        name.set("KCP Netty")
        description.set("Netty support for KCP Protocol")
        url.set("https://github.com/TakWolf/kcp-java")
        inceptionYear.set("2026")
        licenses {
            license {
                name.set("MIT")
                url.set("https://opensource.org/license/mit")
                distribution.set("repo")
            }
        }
        developers {
            developer {
                id.set("TakWolf")
                name.set("TakWolf")
                url.set("https://github.com/TakWolf")
            }
        }
        scm {
            url.set("https://github.com/TakWolf/kcp-java")
            connection.set("scm:git:git://github.com/TakWolf/kcp-java.git")
            developerConnection.set("scm:git:ssh://git@github.com/TakWolf/kcp-java.git")
        }
    }

    publishToMavenCentral()
    signAllPublications()
}
