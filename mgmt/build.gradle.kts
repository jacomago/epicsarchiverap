import java.io.FileOutputStream

plugins {
	war
}

val repoDir = rootProject.layout.projectDirectory
val shared = project(":shared")
val distDir = shared.layout.projectDirectory.dir("src/main/dist/org/epics/archiverappliance")

dependencies {
	implementation(libs.commons.fileupload2.jakarta)
	implementation(libs.commons.fileupload2.core)
	implementation(libs.commons.io)
	implementation(libs.commons.lang3)
	testImplementation(libs.junit.jupiter.api)
	testImplementation(libs.mockito)
	testImplementation(libs.tomcat.servlet.api)
	testRuntimeOnly(libs.junit.jupiter.engine)
	testRuntimeOnly(libs.junit.platform.launcher)
}

val bplMappings = repoDir.file("docs/api/mgmtpathmappings.txt")
tasks.register<JavaExec>("generateBPLActionsMappings") {
	group = "documentation"
	description = "Generates the management BPL path mappings for Javadoc."
	outputs.file(bplMappings)
	doFirst {
		bplMappings.asFile.parentFile.mkdirs()
		standardOutput = FileOutputStream(bplMappings.asFile)
	}
	mainClass.set("org.epics.archiverappliance.mgmt.BPLServlet")
	classpath = sourceSets.main.get().let { it.runtimeClasspath + it.compileClasspath }
}

tasks.war {
	dependsOn(":shared:sphinx")
	from(distDir.dir("config/persistence")) {
		include("*.sql")
		into("install")
	}
	from(repoDir.dir("docs/build")) {
		exclude("**/.doctrees")
		into("ui/help")
	}
	from(repoDir.file("docs/source/samples/deployMultipleTomcats.py")) { into("install") }
	from(distDir.dir("common/scripts")) {
		filePermissions { unix("755") }
		into("install/pbutils")
	}
}
