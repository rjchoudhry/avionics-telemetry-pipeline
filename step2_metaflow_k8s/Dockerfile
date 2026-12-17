# syntax=
FROM python:3.11-slim

WORKDIR /app

# Avoid Python buffering logs show up promply in K8s / Metaflow
ENV PYTHONUNBUFFERED=1 \ 
PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY telemetry_flow.py .

ENTRYPOINT [ "python", "telemetry_flow.py" ]