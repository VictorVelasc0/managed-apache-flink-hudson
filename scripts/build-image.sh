#!/bin/bash

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$PROJECT_ROOT"

# Check flink version from requirements.txt and export it as an environment variable for docker compose
FLINK_VERSION=$(grep -E '^apache-flink==' requirements/requirements.txt | head -n1 | cut -d'=' -f3)
if [ -z "${FLINK_VERSION}" ]; then
	echo "Error: Could not read apache-flink version from requirements/requirements.txt"
	exit 1
fi

# Track to the Dockerfile path for building the image
DOCKERFILE_PATH="docker/Dockerfile"

# Build the Docker image using the specified target and tag
docker build --no-cache --build-arg FLINK_VERSION="${FLINK_VERSION}" --tag apache-flink -f "$DOCKERFILE_PATH" .

# Compile all Maven jobs so local Docker runtime has fresh JAR artifacts.
chmod +x "$SCRIPT_DIR/build-maven.sh"
"$SCRIPT_DIR/build-maven.sh" --all
