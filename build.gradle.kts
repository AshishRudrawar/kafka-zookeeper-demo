plugins {
    java
    application
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.apache.kafka:kafka-clients:3.6.1")
    implementation("org.slf4j:slf4j-api:2.0.11")
    implementation("org.slf4j:slf4j-simple:2.0.11")
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.1")
    testImplementation("org.testcontainers:testcontainers:1.19.3")
    testImplementation("org.testcontainers:kafka:1.19.3")
}

java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

application {
    mainClass.set("com.example.kafka.KafkaDemo")
}

tasks.register<JavaExec>("runProducer") {
    group = "application"
    description = "Run Kafka producer"
    mainClass.set("com.example.kafka.Producer")
    classpath = sourceSets["main"].runtimeClasspath
    standardInput = System.`in`
    isIgnoreExitValue = false
}

tasks.register<JavaExec>("runConsumer") {
    group = "application"
    description = "Run Kafka consumer"
    mainClass.set("com.example.kafka.Consumer")
    classpath = sourceSets["main"].runtimeClasspath
    standardInput = System.`in`
}

tasks.register<JavaExec>("runDemo") {
    group = "application"
    description = "Run Kafka demo"
    mainClass.set("com.example.kafka.KafkaDemo")
    classpath = sourceSets["main"].runtimeClasspath
    standardInput = System.`in`
}
