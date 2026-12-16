import os
from flask import Flask, request, jsonify
from binance.client import Client
from binance.enums import *

app = Flask(__name__)

API_KEY = os.environ.get("BINANCE_API_KEY", "")
API_SECRET = os.environ.get("BINANCE_API_SECRET", "")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "")

client = Client(API_KEY, API_SECRET)

def cancel_orders_by_trade_id(symbol, trade_id):
    """Yalnızca belirtilen trade_id'ye ait açık emirleri iptal eder, diğer işlemlere dokunmaz."""
    open_orders = client.futures_get_open_orders(symbol=symbol)
    for order in open_orders:
        c_id = order.get('clientOrderId', '')
        if c_id.endswith(f"_{trade_id}"):
            client.futures_cancel_order(symbol=symbol, orderId=order['orderId'])

def sync_and_clean_orphans(symbol="BTCUSDC"):
    """Binance'te açık pozisyon yoksa sahipsiz kalan tüm SL/TP emirlerini temizler."""
    try:
        positions = client.futures_position_information(symbol=symbol)
        has_active_pos = any(float(p['positionAmt']) != 0 for p in positions)
        if not has_active_pos:
            open_orders = client.futures_get_open_orders(symbol=symbol)
            for order in open_orders:
                if order['type'] in ['STOP_MARKET', 'TAKE_PROFIT_MARKET', 'STOP', 'TAKE_PROFIT']:
                    client.futures_cancel_order(symbol=symbol, orderId=order['orderId'])
    except Exception:
        pass

@app.route('/', methods=['GET'])
def home():
    # UptimeRobot her 5 dakikada bir ziyaret ettiğinde sahipsiz SL/TP varsa temizler
    sync_and_clean_orphans("BTCUSDC")
    return "Bot Aktif ve Calisiyor!", 200

@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.json
    if not data or data.get('secret') != WEBHOOK_SECRET:
        return jsonify({"status": "error", "message": "Yetkisiz erisim"}), 403

    symbol = data.get('symbol', 'BTCUSDC')
    action = data.get('action', 'ENTRY')
    trade_id = data.get('tradeId', '')

    try:
        # İşlem TP/SL olduğunda SADECE o işlemin eşini iptal et
        if action == 'CANCEL_PAIR' and trade_id:
            cancel_orders_by_trade_id(symbol, trade_id)
            sync_and_clean_orphans(symbol)
            return jsonify({"status": "success", "message": f"{trade_id} emirleri iptal edildi"})

        # Yeni işlem açılmadan önce sahipsiz SL/TP kalmışsa temizle
        sync_and_clean_orphans(symbol)

        side = data['side']
        pos_side = data['posSide']
        price = float(data['price'])
        qty = float(data['qty'])
        sl_price = float(data['sl'])
        tp_price = float(data['tp'])
        exit_side = SIDE_SELL if side == 'BUY' else SIDE_BUY

        # 1. MAKER (LIMIT) GİRİŞ EMRİ
        client.futures_create_order(
            symbol=symbol,
            side=side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_LIMIT,
            timeInForce='GTX',
            quantity=qty,
            price=price,
            newClientOrderId=f"IN_{trade_id}"
        )

        # 2. BU İŞLEME ÖZEL STOP LOSS
        client.futures_create_order(
            symbol=symbol,
            side=exit_side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_STOP_MARKET,
            stopPrice=sl_price,
            quantity=qty,
            newClientOrderId=f"SL_{trade_id}"
        )

        # 3. BU İŞLEME ÖZEL TAKE PROFIT
        client.futures_create_order(
            symbol=symbol,
            side=exit_side,
            positionSide=pos_side,
            type=FUTURE_ORDER_TYPE_TAKE_PROFIT_MARKET,
            stopPrice=tp_price,
            quantity=qty,
            newClientOrderId=f"TP_{trade_id}"
        )

        return jsonify({"status": "success", "message": f"{trade_id} islemi acildi"})

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 400

if __name__ == '__main__':
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port)
