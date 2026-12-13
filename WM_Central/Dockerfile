FROM python:3.12-slim

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

WORKDIR /data
COPY WM_CENTRAL.py /app/WM_CENTRAL.py
COPY certs/central_cert.pem /app/certs/central_cert.pem

ENV PYTHONUNBUFFERED=1
ENV CENTRAL_CERT=/app/certs/central_cert.pem
ENV CENTRAL_KEY=/app/certs/central_key.pem
ENTRYPOINT ["python", "/app/WM_CENTRAL.py"]
CMD ["5000", "broker", "29092", "8080"]