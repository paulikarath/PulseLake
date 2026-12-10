FROM python:3.12-slim
WORKDIR /app
COPY requirements-app.txt .
RUN pip install --no-cache-dir -r requirements-app.txt
COPY pulselake/ pulselake/
COPY dashboard/ dashboard/
COPY sql/ sql/
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
