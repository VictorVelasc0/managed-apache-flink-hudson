ARG FLINK_VERSION=1.20.1

FROM eclipse-temurin:11-jdk AS jdk-headers

FROM flink:${FLINK_VERSION}

COPY --from=jdk-headers /opt/java/openjdk/include /opt/java/openjdk/include

WORKDIR /app

USER root

RUN apt-get update -y && \
    apt-get install -y \
      python3 \
      python3-pip \
      python3-venv \
      python3-dev \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/flink/tmp && chmod 777 /opt/flink/tmp

RUN ln -s /usr/bin/python3 /usr/bin/python

COPY requirements/requirements.txt /app/requirements.txt
RUN python3 -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN JAVA_HOME=/opt/java/openjdk pip install --no-cache-dir -r /app/requirements.txt

COPY jobs /app/jobs
COPY scripts /app/scripts

# Ensure AWS properties file is available for AWS Managed Flink deployment
# This file is required by config.py for runtime configuration loading
RUN find /app/jobs -name "application_properties.json" -type f -exec chmod 644 {} \;

USER flink
