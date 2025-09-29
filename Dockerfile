FROM prefecthq/prefect:2.11.5-python3.11

# Install OpenJDK-17
RUN apt update && \
    apt-get install -y openjdk-17-jdk ant && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64/

# Install Python packages with specific versions to avoid conflicts
RUN pip install --no-cache-dir \
    prefect==2.14.0 \
    prefect-shell \
    kafka-python \
    pyspark==3.5.0 \
    delta-spark==3.2.0 \
    pandas==2.0.3 \
    "numpy<2"