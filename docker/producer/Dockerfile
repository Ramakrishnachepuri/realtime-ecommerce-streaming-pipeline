FROM python:3.11-slim

WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.6.1 Faker==30.8.2
COPY src/ /app/src/
ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

CMD ["python", "-m", "ecom_pipeline.producer"]
