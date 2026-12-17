import os
import time
import threading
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
                print(f"OTOMATIK TEMIZLENDI: {c_id}", flush=True)
    except Exception as e:
        print(f"IPTAL HATASI: {str(e)}", flush=True)

def watch_and_clean_orders():
    """Arka planda her 5 saniyede bir Binance emirlerini kontrol eder.
    Bir islemin SL'si tetiklendiyse TP'sini, TP'si tetiklendiyse SL'sini aninda siler."""
    symbol = "BTCUSDC"
    while True:
        try:
            open_orders = client.futures_get_open_orders(symbol=symbol)
            # Acik SL ve TP emirlerini trade_id'ye gore grupla
            trade_orders = {}
            for order in open_orders:
                c_id = order.get('clientOrderId', '')
                if c_id.startswith("SL_") or c_id.startswith("TP_"):
                    t_id = c_id.split("_", 1)[1]
                    trade_orders.setdefault(t_id, []).append(c_id)
            
            # Eger bir isleme ait SL ve TP'den biri tetiklenip listeden dustuyse (sadece 1 tanesi kaldiysa)
            # ve giris emri (IN_) artik acik degilse, kalan diger emri aninda iptal et
            open_cids = {o.get('clientOrderId', '') for o in open_orders}
            for t_id, orders_list in trade_orders.items():
                if len(orders_list) == 1 and f"IN_{t_id}" not in open_cids:
                    cancel_orders_by_trade_id(symbol, t_id)
                    
        except Exception:
            pass
        time.sleep(5)

# Arka plan bekcisini baslat
threading.Thread(target=watch_and_clean_orders, daemon=True).start()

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
