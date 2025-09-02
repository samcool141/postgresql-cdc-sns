# syntax=docker/dockerfile:1
FROM public.ecr.aws/docker/library/python:3.11-slim

# System deps for psycopg2 (client + build chain)
# If you use psycopg2-binary in requirements.txt, you can drop build-essential/gcc/libpq-dev
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    gcc \
    libpq-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Make Python friendlier in containers
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install deps first (better layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy app
COPY cdc_to_sns_batch.py /app/cdc_to_sns_batch.py

# Optional: run as non-root
RUN useradd -m appuser
USER appuser

# Default command (env supplies DSN/TOPIC/SLOT/PLUGIN/PUBLICATION)
CMD ["python", "/app/cdc_to_sns_batch.py"]
