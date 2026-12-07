FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY run.py .
COPY dm/ dm/
RUN mkdir -p downloads dm/data

EXPOSE 8090

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8090/api/state', timeout=2).close()"]

CMD ["python", "run.py", "--host", "0.0.0.0", "--dir", "/app/downloads"]
