import os
import time
import hmac
import hashlib
import json
import threading
import requests
import websocket
from urllib.parse import urlencode
from flask import Flask, request, jsonify

app = Flask(__name__)

API_KEY = os.environ.get("BINANCE_API_KEY", "").strip()
API_SECRET = os.environ.get("BINANCE_API_SECRET", "").strip()
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "").strip()

BASE_URL = "https://fapi." + "binance" + ".com"

def binance_request(method, endpoint, params=None):
    if params is None:
        params = {}
    params['timestamp'] = int(time.time() * 1000)
    params['recvWindow'] = 5000
    query_string = urlencode(params)
    signature = hmac.new(API_SECRET.encode('utf-8'), query_string.encode('utf-8'), hashlib.sha256).hexdigest()
    url = f"{BASE_URL}{endpoint}?{query_string}&signature={signature}"
    headers = {"X-MBX-APIKEY": API_KEY}
    
    if method == "GET":
        r = requests.get(url, headers=headers, timeout=10)
    elif method == "POST":
        r = requests.post(url, headers=headers, timeout=10)
    elif method == "DELETE":
        r = requests.delete(url, headers=headers, timeout=10)
    else:
        raise ValueError("Gecersiz metod")
        
    data = r.json()
    if r.status_code != 200:
        raise Exception(f"Binance API Hatasi ({r.status_code}): {data}")
    return data

def cancel_orders_by_trade_id(symbol, trade_id):
    for prefix in ["IN_", "SL_", "TP_"]:
        c_id = f"{prefix}{trade_id}"
        try:
            binance_request("DELETE", "/fapi/v1/order", {"symbol": symbol, "origClientOrderId": c_id})
            print(f"STANDART EMIR IPTAL EDILDI: {c_id}", flush=True)
        except Exception:
            pass

    for prefix in ["SL_", "TP_"]:
        c_id = f"{prefix}{trade_id}"
        try:
            binance_request("DELETE", "/fapi/v1/algoOrder", {"symbol": symbol, "clientAlgoId": c_id})
            print(f"KOSULLU (SL/TP) EMIR IPTAL EDILDI: {c_id}", flush=True)
        except Exception:
            pass

def clean_orphan_orders():
    """Pozisyon kapandiktan sonra acikta kalan sahipsiz SL/TP emirlerini temizler."""
    try:
        positions = binance_request("GET", "/fapi/v2/positionRisk")
        active_symbols = set()
        for p in positions:
            if float(p.get("positionAmt", 0)) != 0:
                active_symbols.add(p["symbol"])

        open_orders = binance_request("GET", "/fapi/v1/openOrders")
        for o in open_orders:
            sym = o["symbol"]
            c_id = o.get("clientOrderId", "")
            # Eger o coin'de acik pozisyon yoksa ama SL_ veya TP_ emri duruyorsa sil
            if sym not in active_symbols and (c_id.startswith("SL_") or c_id.startswith("TP_")):
                binance_request("DELETE", "/fapi/v1/order", {"symbol": sym, "orderId": o["orderId"]})
                print(f"YETIM EMIR TEMIZLENDI: {sym} - {c_id}", flush=True)
    except Exception as e:
        print(f"TEMIZLIK KONTROL HATASI: {str(e)}", flush=True)

def start_futures_user_stream():
    time.sleep(5)
    while True:
        try:
            headers = {"X-MBX-APIKEY": API_KEY}
            res = requests.post(f"{BASE_URL}/fapi/v1/listenKey", headers=headers, timeout=10).json()
            listen_key = res.get("listenKey")
            if not listen_key:
                time.sleep(60)
                continue

            ws_url = "wss://fstream." + "binance" + ".com/ws/" + listen_key
            print("WEBSOCKET BAGLANDI VE DINLIYOR...", flush=True)

            def on_message(ws, message):
                data = json.loads(message)
                event_type = data.get('e')
                
                if event_type == 'ORDER_TRADE_UPDATE':
                    order_info = data.get('o', {})
                    status = order_info.get('X')
                    c_id = order_info.get('c', '')
                    symbol = order_info.get('s', 'BTCUSDC')
                    if status == 'FILLED' and (c_id.startswith("SL_") or c_id.startswith("TP_")):
                        trade_id = c_id.split("_", 1)[1]
                        cancel_orders_by_trade_id(symbol, trade_id)

                elif event_type == 'ALGO_UPDATE':
                    order_info = data.get('o', {})
                    status = order_info.get('X') or order_info.get('algoStatus')
                    c_id = order_info.get('caid', '') or order_info.get('c', '')
                    symbol = order_info.get('s', 'BTCUSDC')
                    if status in ['TRIGGERED', 'FILLED', 'FINISHED'] and (c_id.startswith("SL_") or c_id.startswith("TP_")):
                        trade_id = c_id.split("_", 1)[1]
                        cancel_orders_by_trade_id(symbol, trade_id)

            def keep_alive():
                while True:
                    time.sleep(1800)
                    try:
                        requests.put(f"{BASE_URL}/fapi/v1/listenKey", headers=headers, timeout=10)
                    except Exception:
                        break

            threading.Thread(target=keep_alive, daemon=True).start()
            ws = websocket.WebSocketApp(ws_url, on_message=on_message)
            ws.run_forever()
        except Exception:
            time.sleep(30)

threading.Thread(target=start_futures_user_stream, daemon=True).start()

@app.route('/', methods=['GET'])
def home():
    # UptimeRobot her ping attiginda acikta kalan yetim emirleri de kontrol edip siler
    threading.Thread(target=clean_orphan_orders, daemon=True).start()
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
        exit_side = 'SELL' if side == 'BUY' else 'BUY'

        # 1. LIMIT GIRIS EMRI
        binance_request("POST", "/fapi/v1/order", {
            "symbol": symbol,
            "side": side,
            "positionSide": pos_side,
            "type": "LIMIT",
            "timeInForce": "GTC",
            "quantity": qty,
            "price": price,
            "newClientOrderId": f"IN_{trade_id}"
        })

        # 2. BU ISLEME OZEL STOP LOSS (Sadece mevcut pozisyonu kapatir)
        binance_request("POST", "/fapi/v1/order", {
            "symbol": symbol,
            "side": exit_side,
            "positionSide": pos_side,
            "type": "STOP_MARKET",
            "stopPrice": sl_price,
            "quantity": qty,
            "closePosition": "false",
            "newClientOrderId": f"SL_{trade_id}"
        })

        # 3. BU ISLEME OZEL TAKE PROFIT (Sadece mevcut pozisyonu kapatir)
        binance_request("POST", "/fapi/v1/order", {
            "symbol": symbol,
            "side": exit_side,
            "positionSide": pos_side,
            "type": "TAKE_PROFIT_MARKET",
            "stopPrice": tp_price,
            "quantity": qty,
            "closePosition": "false",
            "newClientOrderId": f"TP_{trade_id}"
        })

        print(f"BASARILI: {trade_id} acildi", flush=True)
        return jsonify({"status": "success", "message": f"{trade_id} islemi acildi"})

    except Exception as e:
        print(f"BINANCE HATASI: {str(e)}", flush=True)
        return jsonify({"status": "error", "message": str(e)}), 400

if __name__ == '__main__':
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port)
