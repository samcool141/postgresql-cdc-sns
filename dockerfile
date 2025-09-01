FROM public.ecr.aws/docker/library/python:3.11-slim

# system deps for psycopg2
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential gcc libpq-dev ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY cdc_to_sns_batch.py /app/cdc_to_sns_batch.py

# default command (env will supply DSN/TOPIC/SLOT)
CMD ["python", "/app/cdc_to_sns_batch.py"]
