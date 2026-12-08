FROM python:3.11.15-slim

RUN pip install --no-cache-dir prometheus-client==0.24.1
WORKDIR /app
COPY exporter.py /app/exporter.py
USER 10001:10001
EXPOSE 9417
ENTRYPOINT ["python", "/app/exporter.py"]
