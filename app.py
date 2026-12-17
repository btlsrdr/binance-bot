import os
import json
import threading
import time
import websocket
from flask import Flask, request, jsonify
from binance.client import Client
from binance.enums import *

app = Flask(__name__)

API_KEY = os.environ.get("BINANCE_API_KEY", "")
API_SECRET = os.environ.get("BINANCE_API_SECRET", "")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "")

client = Client(API_KEY, API_SECRET)

def cancel_orders_by_trade_id(symbol, trade_id):
    """Yalnizca belirtilen trade_id'ye ait acik emirleri iptal eder."""
    try:
        open_orders = client.futures_get_open_orders(symbol=symbol)
        for order in open_orders:
            c_id = order.get('clientOrderId', '')
            if c_id.endswith(f"_{trade_id}"):
                client.futures_cancel_order(symbol=symbol, orderId=order['orderId'])
                print(f"WEBSOCKET/SINYAL ILE TEMIZLENDI: {c_id}", flush=True)
    except Exception as e:
        print(f"IPTAL HATASI: {str(e)}", flush=True)

def start_futures_user_stream():
    """Sifir API limiti harcayarak Binance WebSocket uzerinden emir gerceklesmelerini dinler.
    SL veya TP gerceklestigi an esini (diger emri) saniyesinde iptal eder."""
    while True:
        try:
            listen_key = client.futures_stream_get_listen_key()
            ws_url = "wss://fstream." + "binance" + ".com/ws/" + listen_key

            def on_message(ws, message):
                data = json.loads(message)
                if data.get('e') == 'ORDER_TRADE_UPDATE':
                    order_info = data.get('o', {})
                    status = order_info.get('X')       # FILLED, CANCELED vb.
                    c_id = order_info.get('c', '')     # SL_Short_67 veya TP_Short_67
                    symbol = order_info.get('s', 'BTCUSDC')
                    
                    # Eger SL veya TP emri gerceklestiyse (FILLED), ayni islemin diger emrini aninda sil
                    if status == 'FILLED' and (c_id.startswith("SL_") or c_id.startswith("TP_")):
                        trade_id = c_id.split("_", 1)[1]
                        cancel_orders_by_trade_id(symbol, trade_id)

            def keep_alive():
                while True:
                    time.sleep(1800)  # 30 dakikada bir sadece 1 kez listenKey yenile
                    try:
                        client.futures_stream_keepalive(listenKey=listen_key)
                    except Exception:
                        break

            threading.Thread(target=keep_alive, daemon=True).start()
            ws = websocket.WebSocketApp(ws_url, on_message=on_message)
            ws.run_forever()
        except Exception as e:
            print(f"WS BAGLANTI YENILENIYOR: {str(e)}", flush=True)
            time.sleep(30)

# WebSocket dinleyicisini arka planda baslat (Rate limit harcamaz)
threading.Thread(target=start_futures_user_stream, daemon=True).start()

@app.route('/', methods=['GET'])
def home():
    return "Bot Aktif ve Calisiyor!", 200

@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.json
    print("GELEN SINYAL:", data, flush=True)
    
    if not data or data.get('secret') != WEBHOOK_SECRET:
        return jsonify({"status": "error", "message": "Yetkisiz erisim"}), 403

    symbol = data.get('symbol', 'BTCUSDC')
    action = data.get('action', 'ENTRY')
    trade_id = data.get('tradeId', '')

    try:
        if action == 'CANCEL_PAIR' and trade_id:
            cancel_orders_by_trade_id(symbol, trade_id)
            return jsonify({"status": "success", "message": f"{trade_id} emirleri iptal edildi"})

        side = data['side']
        pos_side = data['posSide']
        price = float(data['price'])
        qty = float(data['qty'])
        sl_price = float(data['sl'])
        tp_price = float(data['tp'])
        exit_side = SIDE_SELL if side == 'BUY' else SIDE_BUY

        # 1. LIMIT GIRIS EMRI
        client.futures_create_order(
            symbol=symbol,
            side=side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_LIMIT,
            timeInForce='GTC',
            quantity=qty,
            price=price,
            newClientOrderId=f"IN_{trade_id}"
        )

        # 2. BU ISLEME OZEL STOP LOSS
        client.futures_create_order(
            symbol=symbol,
            side=exit_side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_STOP_MARKET,
            stopPrice=sl_price,
            quantity=qty,
            newClientOrderId=f"SL_{trade_id}"
        )

        # 3. BU ISLEME OZEL TAKE PROFIT
        client.futures_create_order(
            symbol=symbol,
            side=exit_side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_TAKE_PROFIT_MARKET,
            stopPrice=tp_price,
            quantity=qty,
            newClientOrderId=f"TP_{trade_id}"
        )

        print(f"BASARILI: {trade_id} acildi", flush=True)
        return jsonify({"status": "success", "message": f"{trade_id} islemi acildi"})

    except Exception as e:
        print(f"BINANCE HATASI: {str(e)}", flush=True)
        return jsonify({"status": "error", "message": str(e)}), 400

if __name__ == '__main__':
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port)
