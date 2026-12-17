# Ingestion image for Kubernetes: the GDELT producer, topic setup and downloader (ingestion/) with its
# one dependency (requirements.txt, the same pin as the host's .venv). On Kubernetes they run as Jobs next to Kafka (bootstrap kafka:29092), so no
# port-forward sits in the data path. Build context: the repository root.
#   docker build -f deployment/docker/ingestion/Dockerfile -t gnip/ingestion:dev .
FROM python:3.12.12-slim

WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt \
 && useradd --uid 1000 --create-home gnip
COPY --chown=gnip:gnip ingestion/ /app/ingestion/
USER gnip
ENV PYTHONUNBUFFERED=1 KAFKA_BOOTSTRAP=kafka:29092
ENTRYPOINT ["python", "-m"]
