# syntax=docker/dockerfile:1
FROM public.ecr.aws/docker/library/python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Only certs (for HTTPS to AWS APIs)
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY cdc_to_sns_batch.py /app/cdc_to_sns_batch.py

# (Optional) drop root
RUN useradd -m appuser
USER appuser

CMD ["python", "/app/cdc_to_sns_batch.py"]
