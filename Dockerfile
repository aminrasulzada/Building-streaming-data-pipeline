FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app/src

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src src
COPY scripts scripts
COPY migrations migrations

RUN useradd --create-home app && mkdir data && chown app:app data
USER app
