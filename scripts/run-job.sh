#!/bin/bash

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$PROJECT_ROOT"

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
fi

usage() {
    echo "Usage: $0 [--rebuild] <job-name|job-name/main.py|jobs/path.py>" >&2
    echo "" >&2
    echo "Submits a PyFlink job to the local Flink cluster running in Docker." >&2
    echo "Maven is compiled automatically on first run (no target/ JAR found)." >&2
    echo "On subsequent runs the existing JAR is reused for faster iteration." >&2
    echo "" >&2
    echo "Arguments:" >&2
    echo "  <job-name>              Short name of the job, e.g. cdc_mysql_iceberg" >&2
    echo "  <job-name>/main.py      Shorthand path resolved to the job directory" >&2
    echo "" >&2
    echo "Flags:" >&2
    echo "  --rebuild               Force Maven recompilation even if JAR already exists" >&2
    echo "                          Use this when pom.xml or Java sources change" >&2
    echo "" >&2
    echo "Prerequisites:" >&2
    echo "  - Docker is running with Flink services started via start.sh" >&2
    echo "  - A .env file (optional) in the project root with local env vars" >&2
    echo "" >&2
    echo "Environment variables (can be set in .env or exported before calling):" >&2
    echo "  AWS_ACCESS_KEY_ID        AWS credentials for local runs that call AWS services" >&2
    echo "  AWS_SECRET_ACCESS_KEY    AWS credentials" >&2
    echo "  AWS_SESSION_TOKEN        Optional session token for temporary credentials" >&2
    echo "  AWS_REGION               AWS region (default: us-west-2)" >&2
    echo "  ENV=dev                  Set to enable local mode in config.py (IS_LOCAL=true)" >&2
    echo "" >&2
    echo "Examples:" >&2
    echo "  $0 cdc_mysql_iceberg             #  reuse existing JAR" >&2
    echo "  $0 --rebuild cdc_mysql_iceberg   #  force Maven recompilation" >&2
    echo "  $0 cdc_mysql_iceberg/main.py" >&2
}

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    usage
    exit 0
fi

FORCE_REBUILD=false

# Process flags
while [ $# -gt 0 ]; do
    case "${1:-}" in
        --rebuild)
            FORCE_REBUILD=true
            shift
            ;;
        -*)
            echo "Unknown flag: $1" >&2
            usage
            exit 1
            ;;
        *)
            break
            ;;
    esac
done

if [ -z "${1:-}" ]; then
    usage
    exit 1
fi

JOB_INPUT="$1"

# Allow shorthand input like job_name/main.py by resolving it to a job key.
if [[ "$JOB_INPUT" == */main.py ]] && [ -d "jobs/${JOB_INPUT%/main.py}" ]; then
    JOB_INPUT="${JOB_INPUT%/main.py}"
fi

JOB_BASENAME=$(basename "$JOB_INPUT")
JOB_KEY="${JOB_BASENAME%.py}"
JOB_DIR="jobs/$JOB_KEY"

if [ -d "$JOB_DIR" ]; then
    JOB_ENTRYPOINT="/app/jobs/$JOB_KEY/main.py"
    CLASSPATH_JAR_NAME="${JOB_KEY}-runtime.jar"
    
    # Always sync local job files to containers before execution
    echo "Syncing job files to Flink containers..."
    for container_name in jobmanager taskmanager; do
        if docker ps --format '{{.Names}}' | grep -qx "$container_name"; then
            docker exec "$container_name" mkdir -p "/app/jobs/$JOB_KEY"
            docker cp "$JOB_DIR/." "$container_name:/app/jobs/$JOB_KEY/"
        fi
    done
    echo ""

    # Build Maven project if needed:
    #   - First run: no JAR exists yet in target/
    #   - --rebuild flag: pom.xml or Java sources changed
    # Otherwise reuse existing artifacts for faster local iteration.
    if [ -f "$JOB_DIR/pom.xml" ]; then
        existing_jar="$(find "$JOB_DIR/target" -maxdepth 1 -type f -name '*.jar' ! -name 'original-*.jar' 2>/dev/null | head -n 1 || true)"
        if [ "$FORCE_REBUILD" = "true" ] || [ -z "$existing_jar" ]; then
            if [ "$FORCE_REBUILD" = "true" ]; then
                echo "--rebuild requested: recompiling Maven project for $JOB_KEY"
            else
                echo "No JAR found in $JOB_DIR/target — building Maven project for $JOB_KEY"
            fi
            "$SCRIPT_DIR/build-maven.sh" "$JOB_KEY"
        else
            echo "Reusing existing JAR: $(basename "$existing_jar") (use --rebuild to force recompile)"
        fi
    else
        echo "Warning: pom.xml not found in $JOB_DIR. Skipping Maven build."
    fi

    JOB_TARGET_JAR=$(find "$JOB_DIR/target" -maxdepth 1 -type f -name '*.jar' ! -name 'original-*.jar' 2>/dev/null | head -n 1 || true)
    if [ -n "$JOB_TARGET_JAR" ]; then
        # Ensure connector/runtime classes are visible in local Docker classpath
        # for SQL DDL resolution (e.g. Iceberg catalog classes) before execution.
        for container_name in jobmanager taskmanager; do
            if docker ps --format '{{.Names}}' | grep -qx "$container_name"; then
                docker cp "$JOB_TARGET_JAR" "$container_name:/opt/flink/lib/$CLASSPATH_JAR_NAME"
            fi
        done

        JAR_ARGS=(--jarfile "/app/jobs/$JOB_KEY/target/$(basename "$JOB_TARGET_JAR")") # Put JARs in /app from /target that was made from the job's pom.xml
    else
        JAR_ARGS=()
    fi
elif [ -f "$JOB_INPUT" ]; then
    JOB_ENTRYPOINT="/app/${JOB_INPUT#./}"
    JAR_ARGS=()
else
    echo "Job not found: $JOB_INPUT"
    exit 1
fi

echo ""
echo "=============================== Executing Flink Job: $JOB_INPUT ============================================="
echo "Entrypoint: $JOB_ENTRYPOINT"
echo "------------------------------------------------------------------------------------------------------------"
echo ""

AWS_ACCESS_KEY_ID_VALUE="${AWS_ACCESS_KEY_ID:-}"
AWS_SECRET_ACCESS_KEY_VALUE="${AWS_SECRET_ACCESS_KEY:-}"
AWS_SESSION_TOKEN_VALUE="${AWS_SESSION_TOKEN:-}"
AWS_REGION_VALUE="${AWS_REGION:-us-west-2}"

DOCKER_ENV_ARGS=(-e PYTHONPATH=/app)

if [ -n "$AWS_ACCESS_KEY_ID_VALUE" ]; then
    DOCKER_ENV_ARGS+=( -e "AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID_VALUE" )
fi
if [ -n "$AWS_SECRET_ACCESS_KEY_VALUE" ]; then
    DOCKER_ENV_ARGS+=( -e "AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY_VALUE" )
fi
if [ -n "$AWS_SESSION_TOKEN_VALUE" ]; then
    DOCKER_ENV_ARGS+=( -e "AWS_SESSION_TOKEN=$AWS_SESSION_TOKEN_VALUE" )
fi
if [ -n "$AWS_REGION_VALUE" ]; then
    DOCKER_ENV_ARGS+=( -e "AWS_REGION=$AWS_REGION_VALUE" )
fi

docker exec \
    "${DOCKER_ENV_ARGS[@]}" \
    jobmanager /opt/flink/bin/flink run "${JAR_ARGS[@]}" -py "$JOB_ENTRYPOINT" &
FLINK_PID=$!

# Function to handle CTRL+C
cleanup() {
    echo ""
    echo "CTRL+C detected. Attempting to cancel the Flink job..."

    # Get the job ID of the running job
    JOB_ID=$(docker exec jobmanager /opt/flink/bin/flink list --running | grep -oE '[0-9]{2}\.[0-9]{2}\.[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} : [a-z0-9]*' | awk -F' : ' '{print $2}' | tail -1)

    if [ -n "$JOB_ID" ]; then
        docker exec jobmanager /opt/flink/bin/flink cancel "$JOB_ID"
    else
        echo "Could not find running job for $JOB_INPUT"
    fi

    # Kill the background process if still running
    kill $FLINK_PID 2>/dev/null
    exit 130
}

# Trap CTRL+C (SIGINT)
trap cleanup SIGINT

# Wait for the Flink job to finish
wait $FLINK_PID
