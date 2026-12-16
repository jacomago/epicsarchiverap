import com.diffplug.gradle.spotless.SpotlessExtension
import org.apache.tools.ant.taskdefs.condition.Os
import java.io.FileOutputStream

plugins {
	`java-library`
	eclipse
	alias(libs.plugins.analyze)
	alias(libs.plugins.spotless)
	alias(libs.plugins.protobuf)
}

java {
	toolchain {
		languageVersion.set(JavaLanguageVersion.of(25))
	}
}

version = rootProject.version
val repoDir = rootProject.layout.projectDirectory
val stageDir = layout.buildDirectory.dir("stage")
val distDir = layout.projectDirectory.dir("src/main/dist")
val mgmtUi = repoDir.dir("mgmt/src/main/webapp/ui")
val libDir = repoDir.dir("lib")
val apiDocsDir = repoDir.dir("docs/api")
val archapplsite = providers.environmentVariable("ARCHAPPL_SITEID").orElse("tests").get()
val siteDir = repoDir.dir("src/sitespecific/$archapplsite").asFile.let {
	if (it.isDirectory) it else rootProject.file(archapplsite)
}
val runTestsSequentially = providers.gradleProperty("ARCHAPPL_SEQUENTIAL_TESTS")
	.map(String::toBoolean).getOrElse(false)

tasks.jar {
	archiveFileName.set("shared.jar")
}

repositories {
	ivy {
		url = uri("https://github.com/")
		patternLayout { artifact("/[organisation]/[module]/archive/[revision].[ext]") }
		metadataSources { artifact() }
	}
}

val viewer = configurations.create("viewer")

dependencies {
	// Local JARs
	implementation(files(libDir.file("jamtio_071005.jar"), libDir.file("redisnio_0.0.1.jar")))

	// GitHub dependency via Ivy
	viewer("archiver-appliance:svg_viewer:${libs.versions.svg.viewer.get()}@zip")

	// Provided by Servlet Container (e.g., Tomcat)
	compileOnly(libs.tomcat.servlet.api)

	// Core Libraries
	implementation(libs.jca)
	implementation(libs.guava)
	implementation(libs.hazelcast)
	implementation(libs.jedis)
	implementation(libs.jython)
	implementation(libs.protobuf.java)
	implementation(libs.core.pva)
	implementation(libs.jakarta.validation)

	// Apache Commons
	implementation(libs.commons.codec)
	implementation(libs.commons.fileupload2.jakarta)
	implementation(libs.commons.fileupload2.core)
	implementation(libs.commons.io)
	implementation(libs.commons.lang3)
	implementation(libs.commons.math3)
	implementation(libs.commons.validator)
	implementation(libs.commons.compress)


	// HTTP Clients
	implementation(libs.httpclient)
	implementation(libs.httpcore)

	// Metrics exposition. textformats keeps the protobuf format, and its shaded protobuf, out of the wars.
	implementation(libs.prometheus.model)
	implementation(libs.prometheus.textformats)

	// Data Formats & DB
	implementation(libs.jdbm) // clojar dependency
	implementation(libs.json.simple)
	implementation(libs.json)
	implementation(libs.opencsv)
	runtimeOnly(libs.mariadb)

	// Logging
	runtimeOnly(libs.log4j.one.two.api) // TODO remove log4j 1 from dependencies
	implementation(libs.log4j.api)
	implementation(libs.log4j.slf4j2)
	"permitUnusedDeclared"(libs.log4j.slf4j2)
	implementation(libs.log4j.jul)
	"permitUnusedDeclared"(libs.log4j.jul)
	"permitUsedUndeclared"(libs.stax.api)
	testImplementation(libs.log4j.core)
	runtimeOnly(libs.log4j.core)
	runtimeOnly(libs.disruptor) // Needed for async logging

	// Parquet support
	implementation(libs.parquet.protobuf)
	implementation(libs.parquet.column)
	implementation(libs.parquet.common)
	implementation(libs.parquet.hadoop)
	implementation(libs.hadoop.common)
	runtimeOnly(libs.hadoop.client.api)
	runtimeOnly(libs.hadoop.client.runtime)

	// Testing
	testImplementation(libs.junit.jupiter.api)
	testImplementation(libs.junit.jupiter.params)
	testRuntimeOnly(libs.junit.jupiter.engine)
	testImplementation(libs.junit.platform.launcher)
	testImplementation(libs.junit.platform.engine)
	testImplementation(libs.awaitility)
	testImplementation(libs.commons.cli)
	testImplementation(libs.jinjava)
	testImplementation(files(libDir.file("test/BPLTaglets.jar")))
	testImplementation(libs.pbrawclient)
	testImplementation(libs.tomcat.servlet.api)
	testImplementation(libs.mockito)
	testImplementation(libs.tomcat.embed.core)
	testRuntimeOnly(libs.tomcat.embed.jasper)
	testImplementation(libs.testcontainers)
	testImplementation(libs.testcontainers.junit)
	testImplementation(libs.slf4j.api)
}

tasks.register<Delete>("cleanApiDocs") {
	group = "Clean"
	description = "Remove the generated java api docs."
	delete(apiDocsDir)
}

tasks.named("clean") { dependsOn("cleanApiDocs") }

val generateBPLActionsMappings = tasks.register<JavaExec>("generateBPLActionsMappings") {
	group = "Documentation"
	description = "Generates the rest api documentation."
	outputs.file("$apiDocsDir/mgmtpathmappings.txt")
	doFirst {
		apiDocsDir.asFile.mkdirs()
		standardOutput = FileOutputStream("$apiDocsDir/mgmtpathmappings.txt")
	}
	mainClass.set("org.epics.archiverappliance.mgmt.BPLServlet")
	classpath = sourceSets.main.get().runtimeClasspath + sourceSets.main.get().compileClasspath
}

val generateJavaDocTagletScriptables = tasks.register<JavaExec>("generateJavaDocTagletScriptables") {
	group = "Documentation"
	description = "Generates the rest api documentation."
	dependsOn(generateBPLActionsMappings)
	mainClass.set("org.epics.archiverappliance.common.taglets.ProcessMgmtScriptables")
	inputs.file("$apiDocsDir/mgmt_scriptables.txt")
	outputs.file("$apiDocsDir/mgmt_scriptables.html")
	classpath = sourceSets.main.get().runtimeClasspath
	workingDir = repoDir.asFile
}

// The shipped BPL taglets read and write docs/api relative to Javadoc's working
// directory. Run this task in the root project, using shared's sources and classpath.
val applianceJavadocTool = javaToolchains.javadocToolFor(java.toolchain)
val applianceJavadoc = rootProject.tasks.register<Javadoc>("javadoc") {
	group = "documentation"
	description = "Generates Javadoc and the BPL API reference."
	dependsOn(generateBPLActionsMappings)
	finalizedBy(generateJavaDocTagletScriptables)
	javadocTool.set(applianceJavadocTool)
	setDestinationDir(rootProject.layout.buildDirectory.dir("docs/javadoc").get().asFile)
	classpath = sourceSets.main.get().let { it.output + it.compileClasspath }
	title = "EPICS Archiver Appliance"
	doFirst {
		copy {
			from(
				repoDir.file("LICENSE"),
				layout.projectDirectory.file("src/main/proto/EPICSEvent.proto")
			)
			into(repoDir.dir("docs"))
		}
	}
	outputs.file("$apiDocsDir/mgmt_scriptables.txt")
	source = sourceSets.main.get().allJava

	options {
		require(this is StandardJavadocDocletOptions) // workaround https://github.com/gradle/gradle/issues/7038
		author(true)
		version(true)
		isUse = true
		links("https://docs.oracle.com/en/java/javase/12/docs/api/")
		taglets(
			"org.epics.archiverappliance.taglets.BPLActionTaglet",
			"org.epics.archiverappliance.taglets.BPLActionParamTaglet",
			"org.epics.archiverappliance.taglets.BPLActionEndTaglet"
		)
		tagletPath(libDir.file("test/BPLTaglets.jar").asFile)
	}
}

tasks.javadoc {
	dependsOn(applianceJavadoc)
	enabled = false
}

val siteClasspath = sourceSets.main.get().let { it.runtimeClasspath + it.compileClasspath }

tasks.register<JavaExec>("syncStaticContentHeaderFooters") {
	group = "Staging"
	description = "Updates the headers and footers in the management UI sources."
	mainClass.set("org.epics.archiverappliance.mgmt.bpl.SyncStaticContentHeadersFooters")
	args(mgmtUi.file("index.html").asFile, mgmtUi.asFile)
	classpath = siteClasspath
}

val stageSvgViewer = tasks.register<Zip>("stageSvgViewer") {
	group = "Staging"
	description = "Copy svg viewer project for assembling"

	val archPath = viewer.singleFile

	from(zipTree(archPath)) {
		include("svg_viewer-*/**")

		eachFile {
			val newPath = RelativePath(true, *relativePath.segments.drop(1).toTypedArray())
			relativePath = newPath
		}
	}

	archiveFileName.set("viewer.zip")
	includeEmptyDirs = false
	destinationDirectory.set(layout.buildDirectory.dir("viewer"))
}

// Stage generated files and run the site's Ant hook on copies, never the source tree.
val siteBuild = siteDir.resolve("build.xml")

tasks.register<Sync>("stage") {
	group = "Staging"
	description = "Stages web assets and applies the selected site customization."
	into(stageDir)
	// Keep the legacy stage paths expected by built-in and external site Ant scripts.
	from(mgmtUi.dir("comm")) { into("org/epics/archiverappliance/staticcontent") }
	from(mgmtUi) {
		exclude("comm/**")
		into("org/epics/archiverappliance/mgmt/staticcontent")
	}
	from(distDir) { include("org/epics/archiverappliance/retrieval/staticcontent/**") }
	from(stageSvgViewer) { into("org/epics/archiverappliance/retrieval/staticcontent") }
	inputs.property("applianceVersion", project.version.toString())
	inputs.property("site", archapplsite)
	if (siteBuild.isFile) {
		inputs.dir(siteDir)
		inputs.files(siteClasspath)
	}
	doLast {
		destinationDir.resolve("org/epics/archiverappliance/staticcontent/version.txt")
			.writeText("Archiver Appliance Version ${project.version}")
		if (siteBuild.isFile) {
			ant.withGroovyBuilder {
				"property"("environment" to "env")
				"ant"("antfile" to siteBuild.absolutePath, "dir" to siteDir) {
					"property"("name" to "archapplsite", "value" to archapplsite)
					"property"("name" to "sitespecificpath", "value" to siteDir.absolutePath)
					"property"("name" to "stage", "value" to destinationDir.absolutePath)
					"property"("name" to "classes", "value" to siteClasspath.asPath)
				}
			}
		}
	}
}

// Docs Python environment installer. Pass -PdocsInstaller=uv to use uv instead
// of the default pip; both populate the same docs/.venv so the sphinx tasks are
// unaffected by the choice.
val docsInstaller = (project.findProperty("docsInstaller") as String? ?: "pip").lowercase()
require(docsInstaller == "pip" || docsInstaller == "uv") {
	"docsInstaller must be 'pip' or 'uv', got '$docsInstaller'"
}
val venvDir = repoDir.file("docs/.venv").asFile.path
val venvPython = repoDir.file(
	if (Os.isFamily(Os.FAMILY_WINDOWS)) "docs/.venv/Scripts/python.exe" else "docs/.venv/bin/python"
).asFile.path

val docsVenv = tasks.register<Exec>("docsVenv") {
	group = "Documentation"
	description = "Create Python virtual environment for docs. Pass -PdocsInstaller=uv to use uv."
	if (docsInstaller == "uv") {
		commandLine("uv", "venv", venvDir)
	} else {
		val python = if (Os.isFamily(Os.FAMILY_WINDOWS)) "python" else "python3"
		commandLine(python, "-m", "venv", venvDir)
	}
	// Re-run when the installer choice changes so switching uv<->pip rebuilds the venv.
	inputs.property("docsInstaller", docsInstaller)
	outputs.dir(repoDir.dir("docs/.venv"))
	workingDir = repoDir.asFile
}

val docsInstall = tasks.register<Exec>("docsInstall") {
	group = "Documentation"
	description = "Install Sphinx dependencies into docs venv. Pass -PdocsInstaller=uv to use uv."
	dependsOn(docsVenv)
	workingDir = repoDir.dir("docs").asFile
	if (docsInstaller == "uv") {
		// uv installs into the venv targeted explicitly via --python.
		commandLine("uv", "pip", "install", "--python", venvPython, "-q", ".[dev]")
	} else {
		// Use absolute path for pip so it resolves correctly regardless of workingDir
		val pip = repoDir.file(
			if (Os.isFamily(Os.FAMILY_WINDOWS)) "docs/.venv/Scripts/pip.exe" else "docs/.venv/bin/pip"
		).asFile.path
		commandLine(pip, "install", "-q", ".[dev]")
	}
	inputs.file(repoDir.file("docs/pyproject.toml"))
	inputs.property("docsInstaller", docsInstaller)
	// Use a stamp file so Gradle re-runs this when pyproject.toml changes
	outputs.file(repoDir.file("docs/.venv/.installed-stamp"))
	doLast {
		repoDir.file("docs/.venv/.installed-stamp").asFile
			.writeText(repoDir.file("docs/pyproject.toml").asFile.lastModified().toString())
	}
}

tasks.register<Exec>("sphinx") {
	group = "Staging"
	description = "Generate the documentation site."
	dependsOn(applianceJavadoc, docsInstall)
	val sphinxBuild = repoDir.file(
		if (Os.isFamily(Os.FAMILY_WINDOWS)) "docs/.venv/Scripts/sphinx-build.exe" else "docs/.venv/bin/sphinx-build"
	).asFile.path
	workingDir = repoDir.asFile
	commandLine(sphinxBuild, "docs/source", "docs/build")
	inputs.dir(repoDir.dir("docs/source"))
	outputs.dir(repoDir.dir("docs/build"))
}

tasks.register<Exec>("liveviewdocs") {
	group = "Documentation"
	description = "Run Sphinx autobuild server with live reload. Does not include Java API reference — run javadoc first if needed."
	dependsOn(docsInstall)
	val sphinxAutobuild = repoDir.file(
		if (Os.isFamily(Os.FAMILY_WINDOWS)) "docs/.venv/Scripts/sphinx-autobuild.exe" else "docs/.venv/bin/sphinx-autobuild"
	).asFile.path
	workingDir = repoDir.asFile
	commandLine(sphinxAutobuild, "docs/source", "docs/build", "--open-browser")
}

// =================================================================
// Precompile steps
// =================================================================

protobuf {
	// Configure the protoc executable
	protoc {
		// Download from repositories
		artifact = "com.google.protobuf:protoc:${libs.versions.protobufJava.get()}"
	}
}

// Remove test dependencies from the analyzeClassesDependencies task
// workaround for bug in 2.0.0
tasks.named("analyzeClassesDependencies") {
	setDependsOn(dependsOn.filterNot {
		it is String && (it.contains("test") || it.contains("Test"))
	})
}

tasks.withType<Test>().configureEach {
	workingDir = repoDir.asFile
	testClassesDirs = sourceSets.test.get().output.classesDirs
	classpath = sourceSets.test.get().runtimeClasspath

	maxParallelForks = if (runTestsSequentially) {
		1
	} else {
		(Runtime.getRuntime().availableProcessors() / 2).coerceAtLeast(1)
	}

	doFirst {
		temporaryDir.resolve("sts").mkdirs()
		temporaryDir.resolve("mts").mkdirs()
		temporaryDir.resolve("lts").mkdirs()
		temporaryDir.resolve("xlts").mkdirs()
		logger.lifecycle("Running tests with maxParallelForks = {}", maxParallelForks)
	}

	filter {
		includeTestsMatching("*Test")
	}

	maxHeapSize = "1G"
	jvmArgs = (listOf(
		"-Dlog4j1.compatibility=true"
	))

	environment("ARCHAPPL_SHORT_TERM_FOLDER", temporaryDir.resolve("sts").path)
	environment("ARCHAPPL_MEDIUM_TERM_FOLDER", temporaryDir.resolve("mts").path)
	environment("ARCHAPPL_LONG_TERM_FOLDER", temporaryDir.resolve("lts").path)
	environment("ARCHAPPL_XLTS_TERM_FOLDER", temporaryDir.resolve("xlts").path)

	doLast {
		delete(
			temporaryDir.resolve("sts"),
			temporaryDir.resolve("mts"),
			temporaryDir.resolve("lts"),
			temporaryDir.resolve("xlts")
		)
	}
}

tasks.named<ProcessResources>("processTestResources") {
	from(repoDir.dir("src/sitespecific/tests/classpathfiles"))
}

tasks.register<Test>("unitTests") {
	group = "Test"
	description = "Run all unit tests."
	useJUnitPlatform {
		excludeTags("flaky", "integration", "localEpics", "docker")
	}
}

tasks.register<Test>("flakyTests") {
	group = "Test"
	description = "Run unit tests that due to timing or machine specifics, could fail."
	useJUnitPlatform {
		includeTags("flaky")
		excludeTags("slow", "integration", "localEpics", "docker")
	}
}

tasks.register("integrationTestSetup") {
	group = "Test"
	description = "Setup for Integration Tests by backing up Tomcat's conf directory."
	dependsOn(":explodeWars")
}

tasks.register<Test>("integrationTests") {
	group = "Test"
	description = "Run the integration tests, ones that require a tomcat installation."
	testClassesDirs = sourceSets.test.get().output.classesDirs
	classpath = sourceSets.test.get().runtimeClasspath
	maxParallelForks = 1 // Set to > 1 for parallel execution if tests are isolated
	dependsOn("integrationTestSetup")
	useJUnitPlatform {
		includeTags("integration")
		excludeTags("slow", "flaky", "docker")
	}
}

tasks.register<Test>("epicsTests") {
	group = "Test"
	description = "Run the epics integration tests with parallel iocs."
	testClassesDirs = sourceSets.test.get().output.classesDirs
	classpath = sourceSets.test.get().runtimeClasspath
	useJUnitPlatform {
		includeTags("localEpics")
		excludeTags("slow", "flaky", "integration", "docker")
	}
}

tasks.register<Exec>("buildSmoketestImages") {
	group = "Test"
	description = "Build the Docker images used by the smoke test."
	// Build (and tag) the images up front, in a process that keeps the BuildKit
	// session alive. An inline `compose up --build` of this long build can hit
	// "no active session: context deadline exceeded" during the image export.
	workingDir = repoDir.asFile
	commandLine("docker", "compose", "-f", "docker/docker-compose.smoketest.yml", "build")
}

tasks.register<Test>("dockerSmokeTest") {
	group = "Test"
	description = "Run the Docker smoke test, which builds and exercises the packaged image. Requires Docker."
	testClassesDirs = sourceSets.test.get().output.classesDirs
	classpath = sourceSets.test.get().runtimeClasspath
	maxParallelForks = 1
	dependsOn("buildSmoketestImages")
	useJUnitPlatform {
		includeTags("docker")
	}
}

// Configure the default 'test' task
tasks.named<Test>("test") {
	group = "Test"
	useJUnitPlatform {
		excludeTags("integration", "localEpics", "flaky", "slow", "docker")
	}
}

// A lifecycle task to run all test suites.
tasks.register("allTests") {
	group = "Verification"
	description = "Run all the tests."
	dependsOn("unitTests", "integrationTests", "flakyTests", "epicsTests")
}

tasks.register<Test>("automationTests") {
	group = "Verification"
	description = "Run all the tests in an automated environment"
	forkEvery = 1
	maxParallelForks = 1
	dependsOn("integrationTestSetup")
	useJUnitPlatform {
		// Run all tests except the Docker smoke test, which requires a Docker daemon.
		excludeTags("docker")
	}
}

tasks.register<JavaExec>("testRun") {
	workingDir = repoDir.asFile
	group = "Test"
	description = "Runs the application same as for integration tests."
	dependsOn("integrationTestSetup")

	environment("ARCHAPPL_SHORT_TERM_FOLDER", "${layout.buildDirectory.get()}/storage/sts")
	environment("ARCHAPPL_MEDIUM_TERM_FOLDER", "${layout.buildDirectory.get()}/storage/mts")
	environment("ARCHAPPL_LONG_TERM_FOLDER", "${layout.buildDirectory.get()}/storage/lts")
	environment("ARCHAPPL_XLTS_TERM_FOLDER", "${layout.buildDirectory.get()}/storage/xlts")

	mainClass.set("org.epics.archiverappliance.TestRun")
	classpath = sourceSets.test.get().runtimeClasspath
	args("-c2")
}

configure<SpotlessExtension> {
	java {
		targetExclude("**/EPICSEvent.java")
		removeUnusedImports()
		palantirJavaFormat()
		importOrder("", "java|javax|jakarta", "#")
		formatAnnotations()
	}
}
