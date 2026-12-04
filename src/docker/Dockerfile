# Satu image untuk simulator, bridge, archive, dan backfill.
FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY src/docker/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/constants.py ./constants.py
COPY src/simulator ./simulator
COPY src/bridge ./bridge
COPY src/archive ./archive
