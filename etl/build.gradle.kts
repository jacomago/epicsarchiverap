plugins {
	war
}

dependencies {
	implementation(libs.commons.lang3)
	testImplementation(libs.junit.jupiter.api)
	testImplementation(libs.mockito)
	testImplementation(libs.tomcat.servlet.api)
	testRuntimeOnly(libs.junit.jupiter.engine)
	testRuntimeOnly(libs.junit.platform.launcher)
}
