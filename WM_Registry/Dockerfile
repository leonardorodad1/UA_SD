FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY WM_Registry.py .

COPY certs/registry_cert.pem certs/registry_cert.pem

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "WM_Registry.py"]