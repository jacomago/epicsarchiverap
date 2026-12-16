plugins {
	war
}

dependencies {
	implementation(libs.jca)
}

val libDir = rootProject.layout.projectDirectory.dir("lib")

tasks.war {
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
