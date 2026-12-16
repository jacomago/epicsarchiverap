import com.diffplug.gradle.spotless.SpotlessExtension
import java.io.FileOutputStream

plugins {
	base
	alias(libs.plugins.git.version)
	alias(libs.plugins.analyze)
	alias(libs.plugins.spotless)
}

@Suppress("UNCHECKED_CAST")
val gitVersion = extra["gitVersion"] as groovy.lang.Closure<String>
// The version may be overridden by -PprojVersion when Git metadata is unavailable,
// for example in the Docker build context.
val gitWorks = runCatching { gitVersion() }.isSuccess

version = when {
	project.hasProperty("projVersion") -> project.property("projVersion") as String
	gitWorks -> gitVersion()
	else -> {
		logger.error("Failed to get git version; using 'unknown'")
		"unknown"
	}
}

val warProjects = listOf("mgmt", "engine", "etl", "retrieval").map { project(":$it") }
val shared = project(":shared")
val sharedStage = shared.layout.buildDirectory.dir("stage")
// Use the same site for shared staging and WAR classpath overlays.
val archapplsite by extra(providers.environmentVariable("ARCHAPPL_SITEID").orElse("tests").get())
val siteDir by extra(file("sitespecific/$archapplsite").let {
	if (it.isDirectory) it else file(archapplsite)
})

allprojects {
	repositories {
		mavenCentral()
		maven { url = uri("https://clojars.org/repo") }
	}
}

val explodeWars = tasks.register("explodeWars") {
	group = "build"
	description = "Expands the four WARs for embedded Tomcat tests."
}

configure(warProjects) {
	pluginManager.withPlugin("war") {
		dependencies.add("implementation", dependencies.project(mapOf("path" to ":shared")))
		dependencies.add("implementation", libs.log4j.api)
		dependencies.add("implementation", libs.json.simple)
		dependencies.add("compileOnly", libs.tomcat.servlet.api)
		tasks.named<Test>("test") { useJUnitPlatform() }
		// The aggregate Javadoc handles the custom BPL tags for every WAR.
		tasks.named<Javadoc>("javadoc") {
			dependsOn(":javadoc")
			enabled = false
		}
		val app = project.name
		val uiIsSiteStaged = app == "mgmt" || app == "retrieval"
		val stagedWebapp = layout.buildDirectory.dir("webapp")
		val stageWebapp = tasks.register<Sync>("stageWebapp") {
			dependsOn(":shared:stage")
			into(stagedWebapp)
			from(layout.projectDirectory.dir("src/main/webapp")) {
				if (uiIsSiteStaged) exclude("ui/**")
			}
			from(sharedStage.map { it.dir("org/epics/archiverappliance/staticcontent") }) { into("ui/comm") }
			if (uiIsSiteStaged) {
				from(sharedStage.map { it.dir("org/epics/archiverappliance/$app/staticcontent") }) { into("ui") }
			}
		}
		val war = tasks.named<War>("war") {
			archiveFileName.set("$app.war")
			dependsOn(stageWebapp)
			webAppDirectory.set(stagedWebapp)
			if (archapplsite == "tests") {
				from(shared.layout.projectDirectory.file("src/test/resources/log4j2.xml")) { into("WEB-INF/classes") }
			}
			from(siteDir.resolve("classpathfiles")) { into("WEB-INF/classes") }
		}
		rootProject.tasks.register("${app}War") {
			group = "build"
			description = "Builds $app.war."
			dependsOn(war)
		}
		val explode = tasks.register<Sync>("explodeWar") {
			into(rootProject.layout.buildDirectory.dir("exploded/$app"))
			from(war.flatMap { it.archiveFile }.map { zipTree(it) })
		}
		explodeWars.configure { dependsOn(explode) }
	}
}

tasks.assemble {
	dependsOn(":shared:assemble", warProjects.map { "${it.path}:assemble" })
}

tasks.check {
	dependsOn(":shared:check", warProjects.map { "${it.path}:check" })
}

val generateReleaseNotes = tasks.register<Exec>("generateReleaseNotes") {
	group = "Staging"
	description = "Generates the release notes from Git history."
	val releaseNotes = layout.buildDirectory.file("release/RELEASE_NOTES")
	outputs.file(releaseNotes)
	outputs.upToDateWhen { false }
	doFirst {
		val output = releaseNotes.get().asFile
		output.parentFile.mkdirs()
		standardOutput = FileOutputStream(output)
	}
	commandLine("git", "log", "--oneline", "HEAD")
	isIgnoreExitValue = true
}

tasks.register<Tar>("buildRelease") {
	group = "Wars"
	description = "Builds a full release and zips up in a tar file."
	dependsOn(warProjects.map { "${it.path}:war" })
	dependsOn("generateReleaseNotes")

	archiveFileName.set("archappl_v${version}.tar.gz")
	compression = Compression.GZIP
	warProjects.forEach { app ->
		from(app.layout.buildDirectory.file("libs/${app.name}.war"))
	}
	from(generateReleaseNotes)
	from(project.projectDir) {
		include("LICENSE", "NOTICE", "*License.txt")
	}
	val samplesFolder = "docs/source/samples"
	from(samplesFolder) {
		filePermissions {
			user {
				read = true
				write = true
				execute = true
			}
			group {
				read = true
				execute = true
			}
			other {
				read = true
				execute = true
			}
		}
		include("quickstart.sh")
	}
	from(samplesFolder) {
		filePermissions {
			user {
				read = true
				write = true
				execute = true
			}
			group {
				read = true
				execute = true
			}
			other {
				read = true
				execute = true
			}
		}
		include(
			"sampleStartup.sh",
			"deployMultipleTomcats.py",
			"addMysqlConnPool.py",
			"single_machine_install.sh"
		)
		into("install_scripts")
	}
	from("$samplesFolder/site_specific_content") {
		into("sample_site_specific_content")
	}
}

configure<SpotlessExtension> {
	java {
		target(*warProjects.flatMap { app ->
			listOf("${app.name}/src/main/java/**/*.java", "${app.name}/src/test/java/**/*.java")
		}.toTypedArray())
		removeUnusedImports()
		palantirJavaFormat()
		importOrder("", "java|javax|jakarta", "#")
		formatAnnotations()
	}
	format("misc") {
		target("*.gradle.kts", "*/*.gradle.kts", "*.md", ".gitignore")
		trimTrailingWhitespace()
		leadingSpacesToTabs()
		endWithNewline()
	}
	format("styling") {
		target(
			"docs/source/**/*.html",
			"docs/source/**/*.css",
			"docs/source/**/*.md",
			"docs/source/**/docs.js",
			"shared/src/main/**/*.html",
			"shared/src/main/**/*.js",
			"shared/src/main/**/*.css",
			"*/src/main/java/**/*.html",
			"*/src/main/webapp/**/*.html",
			"*/src/main/webapp/**/*.js",
			"*/src/main/webapp/**/*.css"
		)
		prettier()
	}
}

tasks.named("spotlessCheck") { dependsOn(":shared:spotlessCheck") }
tasks.named("spotlessApply") { dependsOn(":shared:spotlessApply") }

defaultTasks("buildRelease")
