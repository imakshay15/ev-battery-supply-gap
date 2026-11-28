FROM python:3.12-slim-bookworm

# PySpark needs a Java runtime (Spark 4 supports Java 17 and 21).
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt requirements-streaming.txt ./
RUN pip install --no-cache-dir -r requirements.txt -r requirements-streaming.txt

COPY src ./src
COPY config ./config
COPY data ./data
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 EVSG_LAKE_DIR=/app/lake EVSG_OUTPUT_DIR=/app/output

# Run as a normal user, not root. Never copy .env or keys into the image.
RUN useradd -m -u 1000 evsg && mkdir -p /app/lake /app/output && chown -R evsg:evsg /app
USER evsg

CMD ["python", "-m", "evsg.pipeline", "all"]
