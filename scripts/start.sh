#!/bin/bash
IMAGE_NAME="apache-flink"

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$PROJECT_ROOT"

# Verify if docker is running or not before starting the services
if ! docker info >/dev/null 2>&1; then
    echo "Error: Cannot connect to the Docker daemon."
    echo "Please ensure Docker is running and try again."
    exit 1
fi

# Verify if flink image exists, if not, build it
if ! docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
    echo "Docker image '$IMAGE_NAME' was not found. Executing build-image.sh in order to prepare environment."
    echo "This may take a while, please be patient."
    "$SCRIPT_DIR/build-image.sh"
fi

# Check flink version from requirements.txt and export it as an environment variable for docker compose
FLINK_VERSION=$(grep -E '^apache-flink==' requirements/requirements.txt | head -n1 | cut -d'=' -f3)
if [ -z "${FLINK_VERSION}" ]; then
    echo "Error: Could not read apache-flink version from requirements/requirements.txt"
    exit 1
fi
export FLINK_VERSION

# Load environment variables from .env file if it exists and prepare --env-file argument for docker compose
# This allows users to customize environment variables for the Flink services by simply creating a .env file in the project root for local development
COMPOSE_ENV_ARGS=()
if [ -f .env ]; then
    while IFS= read -r line || [ -n "$line" ]; do
        case "$line" in
            ''|'#'*|'['*)
                continue
                ;;
        esac

        clean_line=$(printf '%s' "$line" | sed -E 's/^[[:space:]]*//')
        case "$clean_line" in
            [A-Za-z_][A-Za-z0-9_]*=*)
                export "$clean_line"
                ;;
        esac
    done < .env

    COMPOSE_ENV_ARGS+=(--env-file .env)
fi

# Start the Flink services using docker compose
docker compose "${COMPOSE_ENV_ARGS[@]}" -f docker/docker-compose.yml up -d --force-recreate

echo "=============================================="
echo "        Apache Flink Services Started         "
echo "=============================================="
echo ""
echo "Flink JobManager and TaskManager are running."
echo ""
echo "Flink UI is available at: http://localhost:8082"
echo ""
echo "To monitor and manage your Flink jobs, open the above URL in your browser."
echo ""

echo "Running flink logs:"

docker compose "${COMPOSE_ENV_ARGS[@]}" -f docker/docker-compose.yml logs -f taskmanager &


# Wait for the user to stop the services
trap 'echo ""; echo "Stopping flink..."; docker compose "${COMPOSE_ENV_ARGS[@]}" -f docker/docker-compose.yml down; exit' SIGINT

# Keep the script running to allow monitoring of logs
while true; do
    sleep 1
done

echo "Flink services stopped."
