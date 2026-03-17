FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ws_server.py .
COPY client.html .
COPY client.css .

EXPOSE 8084

# --workers: ajustar segun nucleos del VPS (nucleos * 2)
CMD ["uvicorn", "ws_server:app", "--host", "0.0.0.0", "--port", "8084", "--workers", "4"]
