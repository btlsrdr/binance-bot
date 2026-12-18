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

# --- RISK VE HACIM AYARLARI (Pine Script ile Birebir Ayni) ---
RISK_PERCENT  = 0.01   # Gercek bakiyenin %1'i risk
MAX_LEVERAGE  = 10.0   # Maksimum 10x kaldirac siniri
MIN_NOTIONAL  = 105.0  # Binance minimum emir hacmi (USDC)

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

def get_real_futures_balance(asset="USDC"):
    """Binance Futures hesabindaki gercek toplam bakiyeyi okur."""
    balances = binance_request("GET", "/fapi/v2/balance")
    for b in balances:
        if b.get("asset") == asset:
            return float(b.get("balance", 0))
    return 0.0

def calculate_real_qty(entry_price, sl_price, fallback_qty):
    """Binance gercek bakiyesine gore guvenli islem miktarini (qty) hesaplar."""
    try:
        real_balance = get_real_futures_balance("USDC")
        if real_balance <= 0:
            real_balance = get_real_futures_balance("USDT")
            
        stop_dist = abs(entry_price - sl_price)
        if real_balance > 0 and stop_dist > 0 and entry_price > 0:
            risk_amount = real_balance * RISK_PERCENT
            raw_qty     = risk_amount / stop_dist
            max_qty     = (real_balance * MAX_LEVERAGE) / entry_price
            min_qty     = MIN_NOTIONAL / entry_price
            bounded_qty = max(min(raw_qty, max_qty), min_qty)
            final_qty   = round(bounded_qty, 3)
            print(f"GERCEK BAKIYE: {real_balance:.2f} -> HESAPLANAN QTY: {final_qty}", flush=True)
            return final_qty
    except Exception as e:
        print(f"BAKIYE OKUMA HATASI (TV miktari kullanilacak): {str(e)}", flush=True)
    return fallback_qty

def has_open_position(symbol):
    try:
        positions = binance_request("GET", "/fapi/v2/positionRisk", {"symbol": symbol})
        for p in positions:
            if float(p.get("positionAmt", 0)) != 0:
                return True
    except Exception as e:
        print(f"POZISYON KONTROL HATASI: {str(e)}", flush=True)
    return False

def cancel_orders_by_trade_id(symbol, trade_id, check_position=False):
    try:
        binance_request("DELETE", "/fapi/v1/order", {"symbol": symbol, "origClientOrderId": f"IN_{trade_id}"})
        print(f"GIRIS EMRI IPTAL EDILDI: IN_{trade_id}", flush=True)
    except Exception:
        pass

    if check_position and has_open_position(symbol):
        print(f"POZISYON ACIK OLDUGU ICIN SL/TP KORUNDU: {trade_id}", flush=True)
        return

    for prefix in ["SL_", "TP_"]:
        c_id = f"{prefix}{trade_id}"
        try:
            binance_request("DELETE", "/fapi/v1/order", {"symbol": symbol, "origClientOrderId": c_id})
            print(f"STANDART SL/TP IPTAL EDILDI: {c_id}", flush=True)
        except Exception:
            pass

    for prefix in ["SL_", "TP_"]:
        c_id = f"{prefix}{trade_id}"
        try:
            binance_request("DELETE", "/fapi/v1/algoOrder", {"symbol": symbol, "clientAlgoId": c_id})
            print(f"KOSULLU (SL/TP) EMIR IPTAL EDILDI: {c_id}", flush=True)
        except Exception:
            pass

def start_futures_user_stream():
    time.sleep(5)
    while True:
        try:
            headers = {"X-MBX-APIKEY": API_KEY}
            res = requests.post(f"{BASE_URL}/fapi/v1/listenKey", headers=headers, timeout=10).json()
            listen_key = res.get("listenKey")
            if not listen_key:
                print(f"LISTEN KEY BEKLENIYOR: {res}", flush=True)
                time.sleep(120)
                continue

            ws_url = "wss://fstream." + "binance" + ".com/ws/" + listen_key
            print("WEBSOCKET BASARIYLA BAGLANDI VE DINLIYOR...", flush=True)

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
                        cancel_orders_by_trade_id(symbol, trade_id, check_position=False)

                elif event_type == 'ALGO_UPDATE':
                    order_info = data.get('o', {})
                    status = order_info.get('X') or order_info.get('algoStatus')
                    c_id = order_info.get('caid', '') or order_info.get('c', '')
                    symbol = order_info.get('s', 'BTCUSDC')
                    if status in ['TRIGGERED', 'FILLED', 'FINISHED'] and (c_id.startswith("SL_") or c_id.startswith("TP_")):
                        trade_id = c_id.split("_", 1)[1]
                        cancel_orders_by_trade_id(symbol, trade_id, check_position=False)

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
            time.sleep(60)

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
            cancel_orders_by_trade_id(symbol, trade_id, check_position=True)
            return jsonify({"status": "success", "message": f"{trade_id} iptal kontrolu yapildi"})

        side = data['side']
        pos_side = data['posSide']
        price = float(data['price'])
        tv_qty = float(data['qty'])
        sl_price = float(data['sl'])
        tp_price = float(data['tp'])
        exit_side = 'SELL' if side == 'BUY' else 'BUY'

        # Binance gercek bakiyesine gore miktari otomatik hesapla
        qty = calculate_real_qty(price, sl_price, tv_qty)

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

        # 2. YENI ALGO API UZERINDEN STOP LOSS
        binance_request("POST", "/fapi/v1/algoOrder", {
            "algoType": "CONDITIONAL",
            "symbol": symbol,
            "side": exit_side,
            "positionSide": pos_side,
            "type": "STOP_MARKET",
            "triggerPrice": sl_price,
            "quantity": qty,
            "clientAlgoId": f"SL_{trade_id}"
        })

        # 3. YENI ALGO API UZERINDEN TAKE PROFIT
        binance_request("POST", "/fapi/v1/algoOrder", {
            "algoType": "CONDITIONAL",
            "symbol": symbol,
            "side": exit_side,
            "positionSide": pos_side,
            "type": "TAKE_PROFIT_MARKET",
            "triggerPrice": tp_price,
            "quantity": qty,
            "clientAlgoId": f"TP_{trade_id}"
        })

        print(f"BASARILI: {trade_id} ({qty} BTC) ve SL/TP emirleri acildi", flush=True)
        return jsonify({"status": "success", "message": f"{trade_id} islemi acildi"})

    except Exception as e:
        print(f"BINANCE HATASI: {str(e)}", flush=True)
        return jsonify({"status": "error", "message": str(e)}), 400

if __name__ == '__main__':
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port)
