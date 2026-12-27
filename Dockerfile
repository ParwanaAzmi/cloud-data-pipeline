FROM python:3.12-slim

# Install OpenJDK 21 (supported by PySpark 4.x, available in Debian trixie) and clean up apt cache
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-21-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY data/ ./data/
COPY sql/ ./sql/

CMD ["python", "src/glue_etl_job.py", "--mode", "local", "--input", "data/raw_sales.csv", "--output", "data/processed_sales", "--quarantine", "data/quarantined_sales"]
