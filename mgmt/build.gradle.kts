plugins {
	war
}

val repoDir = rootProject.layout.projectDirectory
val shared = project(":shared")
val sharedStage = shared.layout.buildDirectory.dir("stage")
val distDir = shared.layout.projectDirectory.dir("src/main/dist/org/epics/archiverappliance")

tasks.war {
	dependsOn(":shared:sphinx")
	from(sharedStage.map { it.dir("org/epics/archiverappliance/mgmt/staticcontent") }) { into("ui") }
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
