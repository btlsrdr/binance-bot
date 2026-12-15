import os
from flask import Flask, request, jsonify
from binance.client import Client
from binance.enums import *

app = Flask(__name__)

API_KEY = os.environ.get("BINANCE_API_KEY", "")
API_SECRET = os.environ.get("BINANCE_API_SECRET", "")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "")

client = Client(API_KEY, API_SECRET)

@app.route('/', methods=['GET'])
def home():
    return "Bot Aktif ve Calisiyor!", 200

@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.json
    if not data or data.get('secret') != WEBHOOK_SECRET:
        return jsonify({"status": "error", "message": "Yetkisiz erisim"}), 403

    symbol = data.get('symbol', 'BTCUSDC')
    action = data.get('action', 'ENTRY')

    try:
        if action == 'CANCEL_LIMIT':
            open_orders = client.futures_get_open_orders(symbol=symbol)
            for order in open_orders:
                if order['type'] == 'LIMIT':
                    client.futures_cancel_order(symbol=symbol, orderId=order['orderId'])
            return jsonify({"status": "success", "message": "Bekleyen limit emirleri iptal edildi"})

        side = data['side']
        pos_side = data['posSide']
        price = float(data['price'])
        qty = float(data['qty'])
        sl_price = float(data['sl'])
        tp_price = float(data['tp'])
        exit_side = SIDE_SELL if side == 'BUY' else SIDE_BUY

        # 1. MAKER (LIMIT) GIRIS EMRI
        client.futures_create_order(
            symbol=symbol,
            side=side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_LIMIT,
            timeInForce='GTX',
            quantity=qty,
            price=price
        )

        # 2. BAGIMSIZ STOP LOSS
        client.futures_create_order(
            symbol=symbol,
            side=exit_side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_STOP_MARKET,
            stopPrice=sl_price,
            quantity=qty
        )

        # 3. BAGIMSIZ TAKE PROFIT
        client.futures_create_order(
            symbol=symbol,
            side=exit_side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_TAKE_PROFIT_MARKET,
            stopPrice=tp_price,
            quantity=qty
        )

        return jsonify({"status": "success", "message": f"{pos_side} islemi acildi"})

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 400

if __name__ == '__main__':
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port)
