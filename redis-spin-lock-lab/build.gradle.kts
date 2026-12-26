plugins { java }

repositories { maven { url = uri("https://repo1.maven.org/maven2") } }

dependencies {
    implementation(platform("org.springframework.boot:spring-boot-dependencies:4.1.1"))
    implementation("io.lettuce:lettuce-core")
    implementation("org.springframework.integration:spring-integration-redis")
    implementation("org.redisson:redisson:4.8.0")
    implementation("org.slf4j:slf4j-simple:2.0.17")
}

tasks.withType<JavaCompile> { options.release.set(21) }

tasks.register<Jar>("fatJar") {
    archiveFileName.set("lab.jar")
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    manifest { attributes["Main-Class"] = "lab.Main" }
    from(sourceSets.main.get().output)
    dependsOn(configurations.runtimeClasspath)
    from({ configurations.runtimeClasspath.get().map { if (it.isDirectory) it else zipTree(it) } })
    exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA")
}
