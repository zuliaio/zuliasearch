import com.google.protobuf.gradle.id
//import com.google.protobuf.gradle.protobuf

plugins {
    alias(libs.plugins.protobuf)
}

defaultTasks("generateProto", "version", "build")

description = "Zulia Common"

dependencies {
    api(projects.zuliaUtil)
    api(libs.annontations)
    api(libs.grpc.netty.shaded)
    api(libs.grpc.protobuf)
    api(libs.grpc.stub)
    api(libs.javax.annotation)
    // declared directly because Maven takes the nearest version and ignores a BOM imported by a dependency
    api(libs.protobuf.java)
    api(libs.protobuf.java.util)
    api(libs.simplemagic)

}



protobuf {

    protoc {
        artifact = ("com.google.protobuf:protoc:" + libs.versions.protobuf.get())
    }
    plugins {
        id("grpc") {
            artifact = ("io.grpc:protoc-gen-grpc-java:" + libs.versions.grpc.get())
        }
    }
    generateProtoTasks {
        ofSourceSet("main").forEach {
            it.plugins {
                id("grpc")
            }
        }
    }

}

abstract class WriteVersion : DefaultTask() {
    @get:OutputFile
    abstract val outputFile: RegularFileProperty

    @get:Input
    abstract val versionText: Property<String>

    @TaskAction
    fun write() {
        val f = outputFile.get().asFile
        f.parentFile.mkdirs()
        f.writeText(versionText.get())
    }
}

val generateVersion = tasks.register<WriteVersion>("generateVersion") {
    description = "Generates a version file in the build directory"
    outputFile.set(layout.buildDirectory.file("version"))
    // Lazily read the project version
    versionText.set(providers.provider { project.version.toString() })
}

tasks.named<ProcessResources>("processResources") {
    from(generateVersion.flatMap { it.outputFile }) {
        into("/") // put version at the root of resources output
    }
}

tasks.checkPublishedPom {
    requiredDependencies.add("com.google.protobuf:protobuf-java")
}
