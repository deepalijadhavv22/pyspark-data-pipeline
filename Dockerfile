# Runs the pipeline in a container: no local Java/Spark/Hadoop setup needed (handy on Windows).
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt

COPY . .
ENV PYTHONPATH=/app/src

CMD ["python", "-m", "pipeline.main", "--config", "config/pipeline.yaml"]
