plugins {
	war
}

val sharedStage = project(":shared").layout.buildDirectory.dir("stage")

tasks.war {
	from(sharedStage.map { it.dir("org/epics/archiverappliance/retrieval/staticcontent") }) { into("ui") }
}
