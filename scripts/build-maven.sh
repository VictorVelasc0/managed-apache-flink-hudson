#!/bin/bash

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
JOBS_DIR="$PROJECT_ROOT/jobs"

usage() {
    echo "Usage: $0 <job-name|--all>" >&2
}

if [ -z "${1:-}" ]; then
    usage
    exit 1
fi

if ! command -v mvn >/dev/null 2>&1; then
    echo "Error: mvn command not found. Please install Maven (3.8+)." >&2
    exit 1
fi

build_job() {
    local job_name="$1"
    local job_dir="$JOBS_DIR/$job_name"

    if [ ! -d "$job_dir" ]; then
        echo "Error: job directory not found: $job_dir" >&2
        exit 1
    fi

    if [ ! -f "$job_dir/pom.xml" ]; then
        echo "Error: pom.xml not found for job: $job_name" >&2
        exit 1
    fi

    echo "Building Maven job: $job_name"
    (
        cd "$job_dir"
        mvn clean package
    )

    local jar_file
    jar_file=$(find "$job_dir/target" -maxdepth 1 -type f -name '*.jar' ! -name 'original-*.jar' | head -n 1 || true)
    if [ -z "$jar_file" ]; then
        echo "Error: build succeeded but no jar found in $job_dir/target" >&2
        exit 1
    fi

    echo "Built jar: $(basename "$jar_file")"
}

TARGET="$1"

if [ "$TARGET" = "--all" ]; then
    found_any=false
    for pom in "$JOBS_DIR"/*/pom.xml; do
        if [ -f "$pom" ]; then
            found_any=true
            job_name=$(basename "$(dirname "$pom")")
            build_job "$job_name"
        fi
    done

    if [ "$found_any" = false ]; then
        echo "Error: no Maven jobs found under $JOBS_DIR" >&2
        exit 1
    fi
else
    # Accept both job-name and job-name.py inputs.
    job_name="$TARGET"
    job_name="${job_name%.py}"
    build_job "$job_name"
fi

