FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY WM_WS_M.py .

COPY certs/central_cert.pem certs/registry_cert.pem /app/certs/

ENV PYTHONUNBUFFERED=1

ENV CENTRAL_CERT=/app/certs/central_cert.pem
ENV REGISTRY_CERT=/app/certs/registry_cert.pem


WORKDIR /data
ENTRYPOINT ["python", "/app/WM_WS_M.py"]