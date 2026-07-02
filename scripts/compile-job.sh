#!/bin/bash

# This script uses Bash-only features (e.g. process substitution).
# If invoked via `sh`, re-exec with bash transparently.
if [ -z "${BASH_VERSION:-}" ]; then
    exec bash "$0" "$@"
fi

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$PROJECT_ROOT"

usage() {
    echo "Usage: $0 <job-name|job-name.py|--all>" >&2
    echo "" >&2
    echo "Optional env vars:" >&2
    echo "  COMPILE_OUTPUT_DIR=compiled_jobs          Output directory (default: compiled_jobs)" >&2
    echo "  COMPILE_ZIP_SUFFIX=mytag                 Appends -mytag to zip file names" >&2
    echo "  COMPILE_INCLUDE_SHA=true                 Appends git short SHA" >&2
    echo "  COMPILE_INCLUDE_TIMESTAMP=true           Appends UTC timestamp (YYYYMMDDTHHMMSSZ)" >&2
    echo "  COMPILE_PIP_PLATFORM=manylinux2014_x86_64  pip target platform for pyArchives" >&2
    echo "  COMPILE_PYTHON_VERSION=3.11              Python ABI for native wheels in pyArchives" >&2
    echo "  COMPILE_PYTHON_BIN=python3.11            Python executable used to build venv" >&2
    echo "  COMPILE_PYTHON_CANDIDATES='python3.11 python3.12 python3'  Candidate executables when COMPILE_PYTHON_BIN is unset" >&2
    echo "  COMPILE_USE_VENV=true                    Create isolated venv for compile steps (default: true)" >&2
    echo "  COMPILE_SKIP_MAVEN=true                  Reuse existing target/*.jar artifacts and skip mvn clean package" >&2
    echo "  COMPILE_BUILD_ROOT=.build                Hidden temporary build directory" >&2
    echo "  COMPILE_VENV_DIR=.build/.compile_venv    Path for the temporary compile venv" >&2
    echo "  COMPILE_CLEANUP_BUILD_DIR=true           Remove temporary build directory at end" >&2
}

if [ -z "${1:-}" ]; then
    usage
    exit 1
fi

if ! command -v zip >/dev/null 2>&1; then
    echo "Error: zip command not found. Please install zip." >&2
    exit 1
fi

if ! command -v unzip >/dev/null 2>&1; then
    echo "Error: unzip command not found. Please install unzip." >&2
    exit 1
fi

PYTHON_EXE="${COMPILE_PYTHON_BIN:-}"
if [ -z "$PYTHON_EXE" ]; then
    PYTHON_CANDIDATES="${COMPILE_PYTHON_CANDIDATES:-python3.11 python3.12 python3}"
    for candidate in $PYTHON_CANDIDATES; do
        if command -v "$candidate" >/dev/null 2>&1; then
            PYTHON_EXE="$candidate"
            break
        fi
    done

    if [ -z "$PYTHON_EXE" ]; then
        echo "Error: No suitable Python executable found." >&2
        echo "Tried candidates: $PYTHON_CANDIDATES" >&2
        echo "Install Python 3.11 and retry (e.g. 'brew install python@3.11'), or set COMPILE_PYTHON_BIN to a valid Python >= 3.11." >&2
        exit 1
    fi
elif ! command -v "$PYTHON_EXE" >/dev/null 2>&1; then
    echo "Error: Python executable '$PYTHON_EXE' not found." >&2
    echo "Install Python 3.11 and retry (e.g. 'brew install python@3.11'), or set COMPILE_PYTHON_BIN to a valid Python >= 3.11." >&2
    exit 1
fi

python_version_ok="$($PYTHON_EXE -c 'import sys; print(1 if sys.version_info >= (3, 11) else 0)')"
if [ "$python_version_ok" != "1" ]; then
    current_version="$($PYTHON_EXE -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}")')"
    echo "Error: Python >= 3.11 is required for this build. Found: $current_version ($PYTHON_EXE)." >&2
    exit 1
fi

selected_major_minor="$($PYTHON_EXE -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
if [ "$selected_major_minor" != "3.11" ]; then
    echo "Warning: AWS Managed Flink 1.20 recommends Python 3.11; using $selected_major_minor from '$PYTHON_EXE'." >&2
fi

if ! command -v mvn >/dev/null 2>&1; then
    echo "Error: mvn command not found. Please install Maven (3.8+)." >&2
    exit 1
fi

if ! command -v java >/dev/null 2>&1; then
    echo "Error: java command not found. Please install Java (11+)." >&2
    exit 1
fi

OUTPUT_DIR="${COMPILE_OUTPUT_DIR:-compiled_jobs}"
ZIP_SUFFIX="${COMPILE_ZIP_SUFFIX:-}"
PIP_PLATFORM="${COMPILE_PIP_PLATFORM:-manylinux2014_x86_64}"
TARGET_PYTHON_VERSION="${COMPILE_PYTHON_VERSION:-3.11}"
INCLUDE_APP_PROPERTIES="${COMPILE_INCLUDE_APPLICATION_PROPERTIES:-false}"
USE_VENV="${COMPILE_USE_VENV:-true}"
BUILD_ROOT="${COMPILE_BUILD_ROOT:-.build}"
VENV_DIR="${COMPILE_VENV_DIR:-$BUILD_ROOT/.compile_venv}"
CLEANUP_BUILD_DIR="${COMPILE_CLEANUP_BUILD_DIR:-true}"
SKIP_MAVEN="${COMPILE_SKIP_MAVEN:-false}"
PYTHON_BIN="$PYTHON_EXE"

cleanup_tmp_dirs() {
    if [ "$CLEANUP_BUILD_DIR" = "true" ] && [ -d "$BUILD_ROOT" ]; then
        rm -rf "$BUILD_ROOT"
    fi
}

trap cleanup_tmp_dirs EXIT INT TERM

if [ "$USE_VENV" = "true" ]; then
    # Build in an isolated environment so the host global site-packages are never used.
    rm -rf "$VENV_DIR"
    mkdir -p "$(dirname "$VENV_DIR")"
    "$PYTHON_EXE" -m venv "$VENV_DIR"
    PYTHON_BIN="$VENV_DIR/bin/python"
fi

if [ "${COMPILE_INCLUDE_SHA:-false}" = "true" ]; then
    if command -v git >/dev/null 2>&1 && git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
        if git rev-parse --verify HEAD >/dev/null 2>&1; then
            sha_suffix=$(git rev-parse --short HEAD)
            ZIP_SUFFIX="${ZIP_SUFFIX}${ZIP_SUFFIX:+-}${sha_suffix}"
        else
            echo "Warning: COMPILE_INCLUDE_SHA=true but repository has no commits yet. Skipping SHA suffix." >&2
        fi
    fi
fi

if [ "${COMPILE_INCLUDE_TIMESTAMP:-false}" = "true" ]; then
    ts_suffix=$(date -u +"%Y%m%dT%H%M%SZ")
    ZIP_SUFFIX="${ZIP_SUFFIX}${ZIP_SUFFIX:+-}${ts_suffix}"
fi

build_one_job() {
    local job_input="$1"
    local job_key
    local job_dir
    local output_zip
    local build_dir
    local merged_jar_path
    local main_module

    local resolved_job_path=""

    if [ -f "$job_input" ]; then
        resolved_job_path="$job_input"
    elif [ -f "jobs/$job_input" ]; then
        resolved_job_path="jobs/$job_input"
    fi

    if [ -n "$resolved_job_path" ]; then
        job_key="$(basename "$(dirname "$resolved_job_path")")"
    else
        job_key="$(basename "$job_input")"
        job_key="${job_key%.py}"
    fi

    job_dir="jobs/$job_key"

    if [ ! -d "$job_dir" ]; then
        echo "Job directory not found: $job_dir" >&2
        return 1
    fi

    if [ ! -f "$job_dir/pom.xml" ]; then
        echo "Missing Maven project: $job_dir/pom.xml" >&2
        return 1
    fi

    output_zip="$OUTPUT_DIR/$job_key${ZIP_SUFFIX:+-$ZIP_SUFFIX}.zip"
    build_dir="$BUILD_ROOT/$job_key"

    rm -rf "$build_dir"
    mkdir -p "$build_dir/lib" "$OUTPUT_DIR"

    # Build AWS package with only runtime files.
    cp "$job_dir/main.py" "$build_dir/main.py"

    # Copy all subdirectories from the job folder into the build directory,
    # excluding build artifacts and source trees that must not be deployed.
    _deploy_blacklist=("target" "src" ".git" ".github" ".venv" ".build" "__pycache__" ".pytest_cache" "node_modules" ".tox")
    _job_subdirs_file=$(mktemp)
    find "$job_dir" -mindepth 1 -maxdepth 1 -type d > "$_job_subdirs_file"
    while IFS= read -r _job_subdir; do
        _dir_name=$(basename "$_job_subdir")
        _skip=0
        for _excluded in "${_deploy_blacklist[@]}"; do
            if [ "$_dir_name" = "$_excluded" ] || [[ "$_dir_name" == *.egg-info ]]; then
                _skip=1
                break
            fi
        done
        if [ "$_skip" -eq 0 ]; then
            cp -R "$_job_subdir" "$build_dir/"
        fi
    done < "$_job_subdirs_file"
    rm -f "$_job_subdirs_file"

    # Overwrite utils/ with only the .py files (no subdirectories, no pycache)
    # to keep the deployed utils/ flat and predictable.
    mkdir -p "$build_dir/utils"
    find "$job_dir/utils" -maxdepth 1 -type f -name "*.py" -print0 | while IFS= read -r -d '' py_file; do
        cp "$py_file" "$build_dir/utils/"
    done

    # Validate python files using build copy to avoid touching source tree.
    find "$build_dir" -type f -name "*.py" -print0 | while IFS= read -r -d '' py_file; do
        "$PYTHON_BIN" -m py_compile "$py_file"
    done

    # Do not include bytecode caches in deployment package.
    find "$build_dir" -type d -name "__pycache__" -prune -exec rm -rf {} +

    if [ -f "$build_dir/main.py" ]; then
        main_module=""
    elif [ -f "$build_dir/$job_key.py" ]; then
        main_module="$job_key"
    else
        echo "Missing orchestrator module for job '$job_key'. Expected '$build_dir/main.py' or '$build_dir/$job_key.py'" >&2
        return 1
    fi

    # Generate a wrapper only when the orchestrator lives in a module file.
    if [ -n "$main_module" ]; then
        cat > "$build_dir/main.py" <<EOF
from ${main_module} import main


if __name__ == "__main__":
    main()
EOF
    fi

    # AWS Managed Flink requires only one JAR inside the uploaded zip package.
    # Build a single uber-jar using Maven and copy to lib/pyflink-dependencies.jar.
    # Maven pom.xml in job directory handles all dependencies and shading.
    merged_jar_path="$build_dir/lib/pyflink-dependencies.jar"
    mkdir -p "$build_dir/lib"

    # Build Maven project for this job
    job_pom="$PROJECT_ROOT/jobs/$job_key/pom.xml"
    if [ ! -f "$job_pom" ]; then
        echo "Maven project not found: $job_pom. Please create pom.xml for job '$job_key'" >&2
        return 1
    fi

    # Execute Maven build unless skipped via COMPILE_SKIP_MAVEN=true. Skipping is useful when the target/*.jar artifacts are already built and up-to-date.
    if [ "$SKIP_MAVEN" != "true" ]; then
        if ! mvn -f "$job_pom" clean package -DskipTests -q; then
            echo "Failed to build Maven project for job: $job_key" >&2
            return 1
        fi
    fi

    # Find and copy the generated JAR from target directory.
    # Prefer the shaded jar and ignore the original artifact produced by Maven Shade.
    job_target_jar="$(find "$PROJECT_ROOT/jobs/$job_key/target" -maxdepth 1 -type f -name '*.jar' ! -name 'original-*.jar' | head -n 1)"
    if [ -z "$job_target_jar" ] || [ ! -f "$job_target_jar" ]; then
        echo "Maven output JAR not found in: $PROJECT_ROOT/jobs/$job_key/target" >&2
        return 1
    fi

    cp "$job_target_jar" "$merged_jar_path"

    # Runtime properties in Managed Flink are injected by the service at runtime.
    # Keep application_properties.json optional in the ZIP.
    if [ "$INCLUDE_APP_PROPERTIES" = "true" ]; then
        app_props_src="$PROJECT_ROOT/jobs/$job_key/application_properties.json"
        if [ -f "$app_props_src" ]; then
            cp "$app_props_src" "$build_dir/"
            echo "Copied application_properties.json to package"
        else
            echo "Warning: COMPILE_INCLUDE_APPLICATION_PROPERTIES=true but file not found: $app_props_src" >&2
        fi
    fi

    # Build Python packages directory (pyFiles) for AWS Managed Flink.
    # apache-flink is excluded — the managed runtime already provides it.
    # Wheels are fetched for the configured Linux platform + Python ABI to match
    # AWS Managed Flink runtime, regardless of the OS this script runs on.
    # 
    # AWS expects dep/ as an uncompressed directory (not a ZIP within the ZIP).
    # When deployed, configure AWS Runtime Properties: pyFiles = dep/
    tmp_packages="$build_dir/.tmp_packages"
    mkdir -p "$tmp_packages"

    # Remove apache-flink from requirements to avoid installing it in pyArchives, as it's provided by AWS Managed Flink runtime.
    requirements_filtered=$(mktemp)
    grep -v '^apache-flink' "${PROJECT_ROOT}/requirements/requirements.txt" > "$requirements_filtered"

    PIP_DISABLE_PIP_VERSION_CHECK=1 "$PYTHON_BIN" -m pip install \
        --quiet \
        --target "$tmp_packages" \
        --platform "$PIP_PLATFORM" \
        --python-version "$TARGET_PYTHON_VERSION" \
        --only-binary :all: \
        -r "$requirements_filtered"

    rm -f "$requirements_filtered"
    # Copy uncompressed packages directory to dep/ (Managed Flink expects a directory for pyFiles).
    cp -r "$tmp_packages" "$build_dir/dep"
    rm -rf "$tmp_packages"

        # Add package metadata useful for deployment traceability.
    cat > "$build_dir/package-info.json" <<EOF
{
  "job_name": "$job_key",
    "source_config": "$job_pom",
  "generated_at_utc": "$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
}
EOF

    rm -f "$output_zip"
    (
        cd "$build_dir"
        zip -r "../../$output_zip" . >/dev/null
    )

    if ! unzip -t "$output_zip" >/dev/null 2>&1; then
        echo "Invalid zip generated: $output_zip" >&2
        return 1
    fi

    rm -rf "$build_dir"

    echo "Built package: $output_zip"
    echo "Entrypoint for AWS runtime option 'python': main.py"
    echo "JAR for AWS runtime option 'jarfile': lib/pyflink-dependencies.jar"
    echo "Python packages for AWS runtime option 'pyFiles': dep/"
    echo "Runtime options are managed in AWS app configuration (kinesis.analytics.flink.run.options)"
    echo "Python ABI target for pyFiles: ${TARGET_PYTHON_VERSION} (${PIP_PLATFORM})"
    echo "Maven source: $job_pom"
}

if [ "$1" = "--all" ]; then
    found=0
    jobs_list_file=$(mktemp)
    find jobs -mindepth 1 -maxdepth 1 -type d -exec test -f '{}/pom.xml' ';' -print | sort > "$jobs_list_file"
    while IFS= read -r job_dir; do
        [ -z "$job_dir" ] && continue
        found=1
        build_one_job "$(basename "$job_dir")"
    done < "$jobs_list_file"
    rm -f "$jobs_list_file"

    if [ "$found" -eq 0 ]; then
        echo "No jobs with pom.xml found under jobs/." >&2
        exit 1
    fi
else
    build_one_job "$1"
fi

if [ "$CLEANUP_BUILD_DIR" = "false" ]; then
    echo "Temporary build directory retained at: $BUILD_ROOT"
fi
