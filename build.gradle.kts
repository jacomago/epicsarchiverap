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

val apps = listOf("mgmt", "engine", "etl", "retrieval")
val shared = project(":shared")
val sharedStage = shared.layout.buildDirectory.dir("stage")
val archapplsite = providers.environmentVariable("ARCHAPPL_SITEID").orElse("tests").get()
val siteDir = file("src/sitespecific/$archapplsite").let {
	if (it.isDirectory) it else file(archapplsite)
}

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

// Keep the four existing root WAR tasks while the sources move into shared.
val sharedRuntime = providers.provider { shared.configurations.getByName("runtimeClasspath") }
val sharedJar = shared.layout.buildDirectory.file("libs/shared.jar")

val repoDir = layout.projectDirectory
val distDir = shared.layout.projectDirectory.dir("src/main/dist/org/epics/archiverappliance")
val libDir = repoDir.dir("lib")
apps.forEach { app ->
	val war = tasks.register<War>("${app}War") {
		group = "build"
		archiveFileName.set("$app.war")
		destinationDirectory.set(layout.buildDirectory.dir("libs"))
		dependsOn(":shared:stage", ":shared:jar")
		classpath(sharedJar, sharedRuntime)
		webXml = distDir.file("$app/WEB-INF/web.xml").asFile
		from(sharedStage.map { it.dir("org/epics/archiverappliance/staticcontent") }) { into("ui/comm") }
		if (archapplsite == "tests") {
			from(shared.layout.projectDirectory.file("src/test/resources/log4j2.xml")) { into("WEB-INF/classes") }
		}
		from(siteDir.resolve("classpathfiles")) { into("WEB-INF/classes") }
		if (app == "mgmt") {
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
		if (app == "engine") {
			from(libDir.asFile.resolve("native/linux-x86")) {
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
				include("caRepeater")
				into("WEB-INF/lib/native/linux-x86")
			}
			from(libDir.asFile.resolve("native/linux-x86_64")) {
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
				include("caRepeater")
				into("WEB-INF/lib/native/linux-x86_64")
			}
			from(libDir.asFile.resolve("native")) {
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
				include("**/*.so")
				into("WEB-INF/lib/native/linux-x86")
			}
		}
		if (app == "retrieval") {
			from(sharedStage.map { it.dir("org/epics/archiverappliance/retrieval/staticcontent") }) { into("ui") }
		}
	}
	val explode = tasks.register<Sync>("explode${app.replaceFirstChar { it.uppercase() }}War") {
		into(layout.buildDirectory.dir("exploded/$app"))
		from(war.flatMap { it.archiveFile }.map { zipTree(it) })
	}
	explodeWars.configure { dependsOn(explode) }
}

tasks.assemble {
	dependsOn(":shared:assemble", apps.map { "${it}War" })
}

tasks.check {
	dependsOn(":shared:check")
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
	dependsOn(apps.map { "${it}War" })
	dependsOn("generateReleaseNotes")

	archiveFileName.set("archappl_v${version}.tar.gz")
	compression = Compression.GZIP
	apps.forEach { app ->
		from(layout.buildDirectory.file("libs/$app.war"))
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
			"shared/src/main/**/*.css"
		)
		prettier()
	}
}

tasks.named("spotlessCheck") { dependsOn(":shared:spotlessCheck") }
tasks.named("spotlessApply") { dependsOn(":shared:spotlessApply") }

defaultTasks("buildRelease")
