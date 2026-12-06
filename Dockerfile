FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py index.html ./

ENV PORT=8000 \
    SYMBOL=BTCUSDT \
    BINANCE_BASE=https://data-api.binance.vision \
    STATE_DIR=/data

RUN mkdir -p /data
VOLUME ["/data"]
EXPOSE 8000

CMD ["python", "app.py"]
