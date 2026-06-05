FROM apache/airflow:2.9.2

USER root

# Install Java (required by Spark)
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Set Java environment
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# Create project and logs directories
RUN mkdir -p /opt/project /opt/airflow/logs \
    && chown -R airflow: /opt/project /opt/airflow/logs

USER airflow

# Copy requirements.txt and install Python dependencies as airflow user
COPY --chown=airflow:airflow requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/project
