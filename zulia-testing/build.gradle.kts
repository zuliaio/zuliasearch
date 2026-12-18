description = "Zulia Testing"

dependencies {
    api(projects.zuliaUtil)
    api(projects.zuliaClient)
    implementation(libs.gson)
    implementation(libs.graalvm.polyglot)
    // has no jar, only a POM that lists the real dependencies, and Maven has to be told
    implementation(libs.graalvm.js) { artifact { type = "pom" } }
    implementation(libs.logback.classic)
}
