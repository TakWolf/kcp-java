pluginManagement {
    repositories {
        mavenCentral()
        gradlePluginPortal()
    }
}

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        mavenCentral()
    }
}

rootProject.name = "kcp"

include(":kcp")
include(":netty-kcp")
include(":examples:solo-common")
include(":examples:solo-server")
include(":examples:solo-client")
include(":examples:netty-common")
include(":examples:netty-server")
include(":examples:netty-client")
