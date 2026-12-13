# общий для сервисов
FROM python:3.12-slim

WORKDIR /app
COPY common/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

ARG SERVICE
COPY common/hotelcommon /app/common/hotelcommon
COPY schemas /app/schemas
COPY scripts /app/scripts
COPY services/${SERVICE}/app /app/app

ENV PYTHONPATH=/app/common \
    SCHEMA_DIR=/app/schemas \
    PYTHONUNBUFFERED=1 \
    ROOT_PATH=""

EXPOSE 8000
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port 8000 --root-path \"$ROOT_PATH\""]
