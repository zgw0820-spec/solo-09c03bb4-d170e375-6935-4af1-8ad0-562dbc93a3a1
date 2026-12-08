FROM python:3.12-slim

WORKDIR /srv

COPY app/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ .

ENV DATA_DIR=/data \
    SAMPLE_RATE=16000 \
    SEGMENT_SECONDS=1 \
    RECOVERY_WAIT_MS=250 \
    ENABLE_DEBUG_CRASH=1 \
    ENABLE_DEBUG_RECOVERY=1 \
    DEBUG_SLOW_SESSION=old_20261207 \
    DEBUG_RECOVERY_DELAY_MS=4000

EXPOSE 8000
HEALTHCHECK --interval=2s --timeout=2s --start-period=2s \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/', timeout=2)"
CMD ["python", "-m", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
