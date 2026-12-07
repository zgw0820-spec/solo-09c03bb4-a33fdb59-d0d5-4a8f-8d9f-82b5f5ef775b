FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8080

# h2c (cleartext HTTP/2 with prior knowledge); no TLS in this local demo.
CMD ["python", "-m", "app.server"]
