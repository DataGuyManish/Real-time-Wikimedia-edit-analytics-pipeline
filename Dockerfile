FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY spark/ spark/
# Download the Delta and Kafka JARs at build time, so containers start faster.
RUN cd spark && python -c "from common import build_spark; build_spark('warmup').stop()"
COPY . .
ENV PYTHONUNBUFFERED=1
