#!/usr/bin/env bash
# Publishes every module to a folder inside the build directory, then builds a Maven project against it.
# Needs Maven and network access. Run from anywhere.
set -euo pipefail

cd "$(dirname "$0")/../.."

REPO="$PWD/build/maven-client-check/m2"

# an older run would leave a second version here
rm -rf "$REPO/io/zulia"

./gradlew publishToMavenLocal -PskipSigning -Dmaven.repo.local="$REPO"

VERSION="$(ls "$REPO/io/zulia/zulia-client" | grep -v '^maven-metadata')"
echo "Checking Zulia $VERSION from Maven"

maven() {
	mvn --batch-mode --no-transfer-progress --file release/maven-client-check/pom.xml -Dmaven.repo.local="$REPO" -Dzulia.version="$VERSION" "$@"
}

maven clean verify
maven clean verify --activate-profiles all-modules
