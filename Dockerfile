FROM python:3.11-slim

WORKDIR /app

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    APP_DATA_DIR=/tmp/flight_dispatch_stream_data

COPY requirements.txt pyproject.toml README.md ./
COPY configs ./configs
COPY fixtures ./fixtures
COPY docs ./docs
COPY src ./src
COPY tests ./tests

EXPOSE 8000

CMD ["python3", "-m", "flight_dispatch_stream.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
