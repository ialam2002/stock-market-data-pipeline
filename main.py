import json
from kafka import KafkaProducer
from websocket import WebSocketApp
import dotenv
import os

dotenv.load_dotenv()

FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY")
KAFKA_TOPIC = "stock_prices"
KAFKA_BROKER = "localhost:9092"
STOCK_SYMBOLS = ["AAPL", "GOOGL", "MSFT"]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: v.encode('utf-8')
)

def on_message(ws, message):
    data = json.loads(message)
    # Finnhub sends trade data under the 'data' key
    if data.get('type') == 'trade' and 'data' in data:
        for trade in data['data']:
            if trade.get('s') in STOCK_SYMBOLS:
                producer.send(KAFKA_TOPIC, value=json.dumps(trade))

def on_error(ws, error):
    print(f"WebSocket error: {error}")

def on_close(ws, close_status_code, close_msg):
    print(f"WebSocket closed: {close_status_code} {close_msg}")

def on_open(ws):
    print("WebSocket opened")
    for symbol in STOCK_SYMBOLS:
        ws.send(json.dumps({"type": "subscribe", "symbol": symbol}))
# ...existing code...

if __name__ == "__main__":
    ws_url = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"
    ws = WebSocketApp(
        ws_url,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )
    print("Starting Finnhub WebSocket stream...")
    ws.run_forever()
