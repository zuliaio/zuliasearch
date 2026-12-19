plugins {
    java
    idea
    alias(libs.plugins.maven.publish) apply false
    id("io.github.ben-manes.versions") version "0.66.0"
    id("org.owasp.dependencycheck") version "13.0.0"
}

dependencyCheck {
    failBuildOnCVSS = 7.0f
    formats = listOf("HTML", "JSON")
}


allprojects {
    group = "io.zulia"
}

fun isNonStable(version: String): Boolean {
    val stableKeyword = listOf("RELEASE", "FINAL", "GA").any { version.uppercase().contains(it) }
    val regex = "^[0-9,.v-]+(-r)?$".toRegex()
    val isStable = stableKeyword || regex.matches(version)
    return isStable.not()
}

tasks.withType<com.github.benmanes.gradle.versions.updates.DependencyUpdatesTask> {
    rejectVersionIf {
        isNonStable(candidate.version) && !isNonStable(currentVersion)
    }
}




defaultTasks("build")
subprojects {

    plugins.apply("java")
    plugins.apply("idea")
    plugins.apply("java-library")
    plugins.apply("com.vanniktech.maven.publish")

    java {
        sourceCompatibility = JavaVersion.VERSION_25
        targetCompatibility = JavaVersion.VERSION_25
    }

    tasks.withType<AbstractArchiveTask>().configureEach {
        isPreserveFileTimestamps = true
    }

    configure<com.vanniktech.maven.publish.MavenPublishBaseExtension> {
        publishToMavenCentral(automaticRelease = true)
        // the Maven client check publishes to a local folder on machines that hold no signing key
        if (!providers.gradleProperty("skipSigning").isPresent) {
            signAllPublications()
        }

        pom {
            name.set(project.name)
            description.set(project.name)
            url.set("https://zulia.io")
            licenses {
                license {
                    name.set("The Apache License, Version 2.0")
                    url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                }
            }
            developers {
                developer {
                    id.set("mdavis")
                    name.set("Matt Davis")
                    email.set("matt.davis@ascend-tech.us")
                    organization.set("Ascendant Software Technology, LLC")
                    organizationUrl.set("https://www.ascend-tech.us")
                }
                developer {
                    id.set("payam.meyer")
                    name.set("Payam Mayer")
                    email.set("payam.meyer@ascend-tech.us")
                    organization.set("Ascendant Software Technology, LLC")
                    organizationUrl.set("https://www.ascend-tech.us")
                }
            }
            scm {
                connection.set("scm:git:https://github.com/zuliaio/zuliasearch.git")
                developerConnection.set("scm:git:ssh://git@github.com/zuliaio/zuliasearch.git")
                url.set("https://github.com/zuliaio/zuliasearch")
            }
        }
    }

    group = "io.zulia"

    dependencies {
        // Inside subprojects {} the generated accessor would resolve against the subproject, so take the root one.
        val libs = rootProject.libs

        add("testImplementation", platform(libs.junit.bom))
        add("testImplementation", libs.junit.jupiter)
        add("testRuntimeOnly", libs.junit.platform.launcher)

        // These are pulled in transitively only (POI, caffeine, guava, commons-compress, flapdoodle request
        // different versions in different modules, jackson-core via micronaut-serde). Constrain them so every module / every published POM
        // lands on the same version instead of drifting by whichever transitive chain a module happens to
        // include. implementation constraints also reach the test classpaths (testImplementation extends it).
        constraints {
            add("implementation", libs.commons.codec)
            add("implementation", libs.commons.io)
            add("implementation", libs.error.prone.annotations)
            add("implementation", libs.httpclient5)
            add("implementation", libs.jackson.core)
            add("implementation", libs.jackson.databind)
            add("implementation", libs.jna)
            add("implementation", libs.log4j.api)
        }
    }

    tasks.withType<Test> {
        useJUnitPlatform()

        /*
            By default, the unit tests will use an ephemeral, in-memory MongoDB instance for testing the logic.
            If an external mongoDB instance is required/needed, then uncomment the following line and define the connection
            URL for the target mongo instance
        */
        //systemProperty("mongoTestConnection", "mongodb://127.0.0.1:27017");

        workingDir = file("build/")
        jvmArgs = listOf("-Xmx1500m")

    }

}
