# Dockerized Local Environment for Developloy and Validate PyFlink Jobs for AWS Managed Service for Apache Flink

This repository provides a local Dockerized environment to develop, test, and run PyFlink jobs on your machine, and also generate `.zip` artifacts ready to deploy to AWS Managed Service for Apache Flink.

---

## Table of Contents
- [Prerequisites](#prerequisites)
- [Project Structure](#project-structure)
- [Quick Start](#quick-start)
- [Essential Components](#essential-components)
- [Deploy ZIP to AWS Managed Flink](#deploy-zip-to-aws-managed-flink)
- [Troubleshooting](#troubleshooting)

## Prerequisites
Before you start building Flink applications, make sure you have the following installed:
- **Docker** + Docker Compose
- **Python 3.11+** (required to build ZIP packages with `./scripts/compile-job.sh`)
- **Maven 3.8+**
- **Git**

## Project Structure

| Folder | Purpose |
|---------|-----------|
| `jobs/` | Contains all sample PyFlink jobs. Each job has its own `main.py` and `pom.xml` |
| `jobs/<job>/utils` | Contains helper Python files packaged and referenced as `pyFiles` (`dep/`) in AWS |
| `jobs/<job>/application_properties.json` | Contains the job runtime properties used by sample jobs locally |
| `scripts/` | Bash scripts for building, running, and compiling. |
| `docker/` | Docker configuration: Flink image with PyFlink and compose setup to orchestrate JobManager + TaskManager |
| `requirements/` | Global Python dependencies (flink, boto3, ruamel.yaml, pandas, etc) |
| `compiled_jobs/` | **OUTPUT**: ZIP files ready to upload to AWS Managed Service for Apache Flink |
| `.env` | Environment variables and secrets used by sample jobs |

## Quick Start

### Step 1: Clone the Repository

```bash
git clone https://github.com/VictorVelasc0/pyflink-local-runner-aws.git
cd pyflink-local-runner-aws
```

### Step 2: Verify System Requirements

```bash
# Python (3.11+)
python3 --version

# Maven (must be 3.8+)
mvn --version

# Docker
docker --version
docker compose version

# Git
git --version
```

### Step 3: Fill Secrets in .env

```bash
# AWS Credentials
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
# RDS secrets
MYSQL_HOSTNAME=rds_hostname
...
```

**NOTE**: For AWS access key and secret key, the user must have the required permissions to operate in the AWS account. Below is a policy example that grants access to Glue operations and all S3 buckets (for production environments, it is recommended to limit this to a specific bucket and catalog):
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "glue:*"
            ],
            "Resource": "*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:*"
            ],
            "Resource": [
                "*"
            ]
        }
    ]
}
```

### Step 4: Build Docker Image

```bash
./scripts/build-image.sh
```


### Step 5: Start the Local Cluster (JobManager + TaskManager)
```bash
./scripts/start.sh

# In the terminal you will see output like:
# Starting Flink cluster...
# Flink UI is available at: http://localhost:8082
```

### Step 6: Open Flink UI
In your browser, open [Flink UI](http://localhost:8082/)

### Step 7: Run a Job

To run a job, once the cluster is up, open another terminal and run:

```bash

# Run job
./scripts/run-job.sh <job_name>/main.py

# Run job with Maven rebuild (for example, if pom.xml dependencies changed):
./scripts/run-job.sh --rebuild <job_name>/main.py
```

### Step 8: Monitor the Job
Open Flink UI and verify the job is in `RUNNING` state.

### Stop a Job
Run this in the terminal where you executed `./scripts/run-job.sh <job_name>/main.py`
```bash
CTRL+C
```

### Stop the Cluster
To stop the cluster, in the terminal where `./scripts/start.sh` is running:

```bash
CTRL+C
```

---

## Essential Components
Each Flink job requires at least these 3 files to work correctly:

### 1. application_properties.json

This file must use a group array with `PropertyGroupId` and `PropertyMap`. It is consumed locally from `jobs/<job>/application_properties.json`, and in AWS Managed Flink it is configured through runtime properties, overriding values from this repository.

```json
[
  {
    "PropertyGroupId": "ApplicationConfig",
    "PropertyMap": {
      "env": "dev",
      "aws_region": "us-west-2",
  }
]
```

### 2. pom.xml - Java Dependencies and Build

Use this base to create new jobs in `jobs/<job_name>/pom.xml`.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
     xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
     xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <groupId>org.hudson.flink</groupId>
  <artifactId>replace-job-name</artifactId>
  <version>1.0.0</version>
  <packaging>jar</packaging>

  <properties>
    <maven.compiler.source>11</maven.compiler.source>
    <maven.compiler.target>11</maven.compiler.target>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    <flink.version>1.20.1</flink.version>
  </properties>

  <dependencies>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-clients</artifactId>
      <version>${flink.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-python</artifactId>
      <version>${flink.version}</version>
    </dependency>
  </dependencies>
....rest-of-dependencies
    <dependency>
      <groupId>group-id-of-dependency</groupId>
      <artifactId>artifact-name-of-dependency</artifactId>
      <version>version-of-dependency</version>
    </dependency>
  </dependencies>
....rest-of-dependencies

  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.11.0</version>
        <configuration>
          <source>11</source>
          <target>11</target>
        </configuration>
      </plugin>

      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-shade-plugin</artifactId>
        <version>3.5.0</version>
        <executions>
          <execution>
            <phase>package</phase>
            <goals>
              <goal>shade</goal>
            </goals>
            <configuration>
              <createDependencyReducedPom>false</createDependencyReducedPom>
              <shadedArtifactAttached>false</shadedArtifactAttached>
              <finalName>pyflink-dependencies</finalName>
            </configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>
```

### 3. Secrets and Environment Variable Configuration

The `.env.example` file contains the environment variables required to run the project locally, including AWS credentials and secrets.

**To create your local `.env`:**

```bash
cp .env.example .env
```
---

## Deploy ZIP to AWS Managed Flink

Once your job works correctly in the local cluster, you need to compile it into a ZIP file ready to upload to AWS Managed Flink. This process generates a package with all Java dependencies, Python files, and configuration.

### Step 1: Compile Job to ZIP

Use the `compile-job.sh` script to generate the ZIP:

```bash
# Compile a specific job
./scripts/compile-job.sh jobs/<JOB_NAME>

```

**Advanced options:**

```bash
# The script uses environment variables (not flags) for advanced options

# Add suffix to ZIP name
COMPILE_ZIP_SUFFIX=v1.2.0 ./scripts/compile-job.sh jobs/<JOB_NAME>

# Add short commit SHA to ZIP name
COMPILE_ZIP_SUFFIX=v1.2.0 COMPILE_INCLUDE_SHA=true ./scripts/compile-job.sh jobs/<JOB_NAME>

# Add UTC timestamp to ZIP name
COMPILE_ZIP_SUFFIX=v1.2.0 COMPILE_INCLUDE_TIMESTAMP=true ./scripts/compile-job.sh jobs/<JOB_NAME>

# Reuse already-compiled JAR without running Maven (for fast builds that do not require dependency updates)
COMPILE_SKIP_MAVEN=true ./scripts/compile-job.sh jobs/<JOB_NAME>
```

### Step 2: Verify ZIP Contents

The generated ZIP has this recommended structure for AWS Managed Flink:

```bash
# List ZIP contents
unzip -l compiled_jobs/<JOB_NAME>.zip

# Expected output:
# Archive:  compiled_jobs/<JOB_NAME>.zip
#   Length      Date    Time    Name
# ---------  ---------- -----   ----
#       342  2026-06-29 14:30   main.py
#   1245823  2026-06-29 14:30   lib/pyflink-dependencies.jar
#       456  2026-06-29 14:30   dep/utils/__init__.py
#      1234  2026-06-29 14:30   dep/utils/config.py
# ---------                     -------
#   1247855                     4 files
```

**Required structure for AWS:**
- `main.py` → PyFlink job entry point
- `lib/pyflink-dependencies.jar` → Compiled Java dependencies (shade plugin)
- `dep/` → Helper Python modules (utils, config, etc)
- `application_properties.json` → Optional (by default it is not included in the ZIP; in AWS it is read from runtime properties)

### Step 3: Configure Runtime Properties in AWS

In AWS Managed Flink, configure these properties in two groups:

#### Group 1: `kinesis.analytics.flink.run.options`

These are the required PyFlink runtime options in AWS:

```json
{
  "PropertyGroupId": "kinesis.analytics.flink.run.options",
  "PropertyMap": {
    "python": "main.py",
    "jarfile": "lib/pyflink-dependencies.jar",
    "pyFiles": "dep/"
  }
}
```

| Property | Value | Description |
|-----------|-------|-------------|
| `python` | `main.py` | Job entry file |
| `jarfile` | `lib/pyflink-dependencies.jar` | JAR with all Java dependencies |
| `pyFiles` | `dep/` | Folder with helper Python modules |

#### Group 2: `ApplicationConfig`

Configure your job-specific parameters here using `application_properties.json`, for example:

```json
{
  "PropertyGroupId": "ApplicationConfig",
  "PropertyMap": {
    "env": "prod",
    "aws_region": "us-west-2",
    "s3_lakehouse": "s3://tu-bucket-lakehouse",
    "glue_catalog": "AwsDataCatalog",
    "glue_database": "tu_database",
    "scan.startup.mode": "latest-offset",
    "postgres_slot_name": "flink_slot_prod"
  }
}
```

**Important note:** Values in `ApplicationConfig` **override** values from `application_properties.json` included in the ZIP. That is why you can use the same ZIP for `dev`, `stg`, and `prod` by changing only these properties.

### Step 4: Upload ZIP to AWS Managed Flink

1. Create an S3 bucket to store job files (for example: s3://your-app-flink)
2. Upload the previously compiled ZIP from `compiled_jobs/`
3. Open [AWS Managed Flink Console](https://console.aws.amazon.com/flink)
4. Create streaming application Flink 1.2 from scratch
5. Upload application code → Select `compiled_jobs/<JOB_NAME>.zip`
6. Select template type (development for development or production for apps with task scaling)
7. Configure application parameters:
8. Copy values from `kinesis.analytics.flink.run.options`
9. Copy values from `ApplicationConfig` based on environment (stg/prod)
10. Create the application

### Step 5: Run the Job in AWS
In AWS Console, run `Run without snapshot` and monitor logs/metrics in CloudWatch.

---

## Troubleshooting

### Problem 1: "Python not found" or wrong version

**Issue:**
```bash
./scripts/run-job.sh
# Error: python: command not found
# or: Python 3.8 is not supported (requires 3.9+)
```

**Solution:**

```bash
# Check your current version
python3 --version

# If not installed:
brew install python@3.11  # macOS
sudo apt update && sudo apt install -y python3.11 python3.11-venv python3-pip  # Ubuntu/Debian
sudo dnf install -y python3.11 python3.11-pip  # Fedora/RHEL
winget install -e --id Python.Python.3.11  # Windows
```

---

### Problem 2: "Python version error while compiling ZIP"

**Issue:**
```bash
./scripts/compile-job.sh jobs/<JOB_NAME>
# Error: Python >= 3.11 is required for this build. Found: 3.9.6 (python3).
```

**Solution:**

```bash
# Install Python 3.11 following Problem 1 steps

# Run compile-job specifying Python 3.11 binary if you have multiple Python environments
COMPILE_PYTHON_BIN=python3.11 ./scripts/compile-job.sh jobs/<JOB_NAME>
```

---

### Problem 3: "Maven not found"

**Issue:**
```bash
./scripts/build-image.sh
# Error: mvn: command not found
```

**Solution:**

```bash
# Install Maven
brew install maven  # macOS
sudo apt install maven  # Ubuntu

# Verify installation
mvn --version

# If Maven is still not found, add it to PATH
export PATH="/usr/local/maven/bin:$PATH"
```

---

### Problem 4: "Docker is not running"

**Issue:**
```bash
./scripts/start.sh
# Error: Cannot connect to Docker daemon
```

**Solution:**

```bash
# Verify Docker is running
docker ps

# If not, start Docker:
# macOS: Open Docker Desktop from Applications
# Linux: sudo systemctl start docker
# Windows: Open Docker Desktop

# Verify again
docker ps
# Output: CONTAINER ID   IMAGE   COMMAND   (empty if no containers)
```

---

### Problem 5: "Port 8082 already in use"

**Issue:**
```bash
./scripts/start.sh
# Error: bind: address already in use :::8082
```

**Solution:**

```bash
# Option 1: Stop previous process
# Find process using the port
lsof -i :8082  # macOS/Linux
netstat -ano | findstr :8082  # Windows

# Kill the process
kill -9 <PID>  # macOS/Linux
taskkill /PID <PID> /F  # Windows

# Option 2: Force stop Flink containers
docker compose -f docker/docker-compose.yml down --remove-orphans
./scripts/start.sh
```

---

### Problem 6: "Not enough memory for containers"

**Issue:**
```bash
./scripts/start.sh
# Container exits immediately
# Error: OutOfMemory, Exit code: 137
```

**Solution:**

```bash
# Check available memory
free -h  # Linux
vm_stat | perl -ne '/page size of (\d+)/ and $size=$1; /Pages\s+(\d+)/ and printf("%.1f GB\n", $1 * $size / 1024 / 1024 / 1024);'  # macOS

# Increase memory in .env
JOB_MANAGER_MEMORY=2048m  # 2GB for JobManager
TASK_MANAGER_MEMORY=3g  # 3GB for TaskManager

# Then restart
./scripts/start.sh
```

---

### Problem 7: "Maven compilation error"

**Issue:**
```bash
./scripts/build-image.sh
# [ERROR] COMPILATION ERROR
# [ERROR] ... missing dependencies
```

**Solution:**

```bash
# Clean Maven cache
mvn clean -U

# Resolve dependencies again
cd jobs/<job_name>
mvn dependency:resolve
cd ../../

# Retry build
./scripts/build-image.sh

# If it still fails, check pom.xml:
# - Verify dependency versions exist
# - Confirm repositories are available
```

### Problem 8: "java.lang.NoClassDefFoundError"

**Issue:**
```bash
java.lang.NoClassDefFoundError: org/apache/flink/runtime/util/HadoopUtils
```

**Cause:**
This error usually occurs when the job uses Iceberg and does not include class `org.apache.flink.runtime.util.HadoopUtils` in the job Java project.

**Solution:**

Add this class in:
`src/main/java/org/apache/flink/runtime/util/HadoopUtils.java`

```java
package org.apache.flink.runtime.util;

import org.apache.hadoop.conf.Configuration;

public class HadoopUtils {

  public static Configuration getHadoopConfiguration(
      org.apache.flink.configuration.Configuration flinkConfiguration) {
    return new Configuration(false);
  }
}
```

Then rebuild and run again:

```bash
./scripts/run-job.sh --rebuild <job_name>/main.py
```

### Problem 9: "Changes in application_properties.json are not reflected"

**Issue:**
```bash
# You edit application_properties.json but the job still uses old values
```

**Solution:**

```bash
# application_properties.json is loaded EVERY TIME you run a job
# Simply run again:
./scripts/run-job.sh <your_job>/main.py

# 2. Clean build cache
./scripts/build-image.sh --clean

# 3. Rebuild specific job and run it
./scripts/run-job.sh --rebuild <your_job>/main.py
```
