# One image for every service (pipeline job, Kafka consumer/poller, dashboard, MCP server).
# Build from the project root:  docker compose -f docker/docker-compose.yml build
FROM python:3.12-slim-bookworm

# PySpark 4 needs Java 17 or 21. Debian bookworm's default JRE is OpenJDK 17.
# p7zip-full: the Eurostat Comext bulk files are .7z archives (evsg.untrade.comext).
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless curl p7zip-full \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt requirements.lock.txt requirements-streaming.txt requirements-streaming.lock.txt ./
# Exact tested versions (lock files). Change the lock files, not this line, to upgrade.
RUN pip install --no-cache-dir -r requirements.lock.txt -r requirements-streaming.lock.txt

COPY src ./src
COPY jobs ./jobs
COPY config ./config
COPY data ./data
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 \
    EVSG_LAKE_DIR=/app/lake EVSG_OUTPUT_DIR=/app/output EVSG_EVENTS_DIR=/app/data/events

# Run as a normal user (uid 1000), never root. No .env, keys or credentials are copied: on EC2 the
# containers get temporary credentials from the instance role through IMDSv2.
RUN useradd -m -u 1000 evsg && mkdir -p /app/lake /app/output /app/data/events && chown -R evsg:evsg /app
USER evsg

CMD ["python", "-m", "evsg.pipeline", "all"]
