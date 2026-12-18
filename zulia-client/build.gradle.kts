description = "Zulia Client"

dependencies {
    api(projects.zuliaCommon)
    api(projects.zuliaUtil)
    implementation(platform(libs.unirest.java.bom))
    implementation(libs.unirest.core)
    implementation(libs.unirest.gson)
}

