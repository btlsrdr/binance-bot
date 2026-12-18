import os, time, hmac, hashlib, json, threading, requests, websocket
from urllib.parse import urlencode
from flask import Flask, request, jsonify

app = Flask(__name__)

API_KEY = os.environ.get("BINANCE_API_KEY", "").strip()
API_SECRET = os.environ.get("BINANCE_API_SECRET", "").strip()
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "").strip()
BASE_URL = "https://fapi." + "binance" + ".com"

RISK_PERCENT = 0.01
MAX_LEVERAGE = 10.0
MIN_NOTIONAL = 105.0
ACTIVE_SYMBOLS = set(["BTCUSDC"])

def binance_request(method, endpoint, params=None):
    if params is None:
        params = {}
    params['timestamp'] = int(time.time() * 1000)
    params['recvWindow'] = 5000
    qs = urlencode(params)
    sig = hmac.new(API_SECRET.encode('utf-8'), qs.encode('utf-8'), hashlib.sha256).hexdigest()
    url = f"{BASE_URL}{endpoint}?{qs}&signature={sig}"
    headers = {"X-MBX-APIKEY": API_KEY}
    
    if method == "GET": r = requests.get(url, headers=headers, timeout=10)
    elif method == "POST": r = requests.post(url, headers=headers, timeout=10)
    elif method == "DELETE": r = requests.delete(url, headers=headers, timeout=10)
    else: raise ValueError("Gecersiz metod")
        
    data = r.json()
    if r.status_code != 200:
        raise Exception(f"Binance API Hatasi ({r.status_code}): {data}")
    return data

def get_real_futures_balance(asset="USDC"):
    balances = binance_request("GET", "/fapi/v2/balance")
    for b in balances:
        if b.get("asset") == asset:
            return float(b.get("balance", 0))
    return 0.0

def calculate_real_qty(entry_price, sl_price, fallback_qty):
    try:
        bal = get_real_futures_balance("USDC")
        if bal <= 0:
            bal = get_real_futures_balance("USDT")
        stop_dist = abs(entry_price - sl_price)
        if bal > 0 and stop_dist > 0 and entry_price > 0:
            raw_qty = (bal * RISK_PERCENT) / stop_dist
            max_qty = (bal * MAX_LEVERAGE) / entry_price
            min_qty = MIN_NOTIONAL / entry_price
            final_qty = round(max(min(raw_qty, max_qty), min_qty), 3)
            print(f"GERCEK BAKIYE: {bal:.2f} -> HESAPLANAN QTY: {final_qty}", flush=True)
            return final_qty
    except Exception as e:
        print(f"BAKIYE OKUMA HATASI: {str(e)}", flush=True)
    return fallback_qty

def get_position_and_entry_status(symbol):
    has_pos = False
    has_pending_entry = False
    try:
        for p in binance_request("GET", "/fapi/v2/positionRisk", {"symbol": symbol}):
            if float(p.get("positionAmt", 0)) != 0:
                has_pos = True
                break
        for o in binance_request("GET", "/fapi/v1/openOrders", {"symbol": symbol}):
            if o.get("clientOrderId", "").startswith("IN_"):
                has_pending_entry = True
                break
    except Exception as e:
        print(f"DURUM KONTROL HATASI ({symbol}): {str(e)}", flush=True)
        return True, True
    return has_pos, has_pending_entry

def cleanup_orphaned_sl_tp(symbol):
    has_pos, has_pending_entry = get_position_and_entry_status(symbol)
    if has_pos or has_pending_entry:
        return

    try:
        for o in binance_request("GET", "/fapi/v1/openOrders", {"symbol": symbol}):
            c_id = o.get("clientOrderId", "")
            o_type = o.get("type", "")
            if c_id.startswith("SL_") or c_id.startswith("TP_") or "STOP" in o_type or "TAKE_PROFIT" in o_type:
                binance_request("DELETE", "/fapi/v1/order", {"symbol": symbol, "orderId": o.get("orderId")})
                print(f"[TEMIZLENDI - STANDART] Sahipsiz emir silindi: {c_id}", flush=True)
    except Exception as e:
        print(f"STANDART TEMIZLIK HATASI ({symbol}): {str(e)}", flush=True)

    try:
        open_algos = binance_request("GET", "/fapi/v1/openAlgoOrders", {"symbol": symbol})
        orders = open_algos if isinstance(open_algos, list) else open_algos.get("orders", [])
        for order in orders:
            algo_id = order.get("algoId")
            if algo_id:
                binance_request("DELETE", "/fapi/v1/algoOrder", {"symbol": symbol, "algoId": algo_id})
                print(f"[TEMIZLENDI - ALGO] Sahipsiz emir silindi: {order.get('clientAlgoId', '')}", flush=True)
    except Exception as e:
        print(f"ALGO TEMIZLIK HATASI ({symbol}): {str(e)}", flush=True)

def cancel_orders_by_trade_id(symbol, trade_id, check_position=False):
    try:
        binance_request("DELETE", "/fapi/v1/order", {"symbol": symbol, "origClientOrderId": f"IN_{trade_id}"})
        print(f"GIRIS EMRI IPTAL EDILDI: IN_{trade_id}", flush=True)
    except Exception:
        pass

    if check_position:
        has_pos, _ = get_position_and_entry_status(symbol)
        if has_pos:
            print(f"POZISYON ACIK OLDUGU ICIN SL/TP KORUNDU: {trade_id}", flush=True)
            return

    for prefix in ["SL_", "TP_"]:
        c_id = f"{prefix}{trade_id}"
        try: binance_request("DELETE", "/fapi/v1/order", {"symbol": symbol, "origClientOrderId": c_id})
        except Exception: pass
        try: binance_request("DELETE", "/fapi/v1/algoOrder", {"symbol": symbol, "clientAlgoId": c_id})
        except Exception: pass

def background_guardian():
    time.sleep(10)
    print("ARKA PLAN KORUYUCU (GUARDIAN) BASLATILDI...", flush=True)
    while True:
        try:
            for sym in list(ACTIVE_SYMBOLS):
                cleanup_orphaned_sl_tp(sym)
        except Exception as e:
            print(f"GUARDIAN HATASI: {str(e)}", flush=True)
        time.sleep(15)

def start_futures_user_stream():
    time.sleep(3)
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
                ev = data.get('e')
                if ev in ['ORDER_TRADE_UPDATE', 'ALGO_UPDATE']:
                    sym = data.get('o', {}).get('s')
                    if sym:
                        ACTIVE_SYMBOLS.add(sym)
                        threading.Timer(2.0, cleanup_orphaned_sl_tp, args=[sym]).start()
                elif ev == 'ACCOUNT_UPDATE':
                    for pos in data.get('a', {}).get('P', []):
                        sym = pos.get('s')
                        if float(pos.get('pa', 0)) == 0 and sym:
                            ACTIVE_SYMBOLS.add(sym)
                            print(f"POZISYON KAPANDI ({sym}) -> TEMIZLIK BASLATILIYOR...", flush=True)
                            threading.Timer(1.5, cleanup_orphaned_sl_tp, args=[sym]).start()

            def keep_alive():
                while True:
                    time.sleep(1800)
                    try: requests.put(f"{BASE_URL}/fapi/v1/listenKey", headers=headers, timeout=10)
                    except Exception: break

            threading.Thread(target=keep_alive, daemon=True).start()
            websocket.WebSocketApp(ws_url, on_message=on_message).run_forever()
        except Exception as e:
            print(f"WS HATA: {str(e)}", flush=True)
            time.sleep(30)

threading.Thread(target=start_futures_user_stream, daemon=True).start()
threading.Thread(target=background_guardian, daemon=True).start()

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
    ACTIVE_SYMBOLS.add(symbol)
    action = data.get('action', 'ENTRY')
    trade_id = data.get('tradeId', '')

    try:
        if action == 'CANCEL_PAIR' and trade_id:
            cancel_orders_by_trade_id(symbol, trade_id, check_position=True)
            return jsonify({"status": "success", "message": f"{trade_id} iptal kontrolu yapildi"})

        side, pos_side = data['side'], data['posSide']
        price, tv_qty = float(data['price']), float(data['qty'])
        sl_price, tp_price = float(data['sl']), float(data['tp'])
        exit_side = 'SELL' if side == 'BUY' else 'BUY'
        qty = calculate_real_qty(price, sl_price, tv_qty)

        binance_request("POST", "/fapi/v1/order", {
            "symbol": symbol, "side": side, "positionSide": pos_side,
            "type": "LIMIT", "timeInForce": "GTC", "quantity": qty,
            "price": price, "newClientOrderId": f"IN_{trade_id}"
        })
        binance_request("POST", "/fapi/v1/algoOrder", {
            "algoType": "CONDITIONAL", "symbol": symbol, "side": exit_side,
            "positionSide": pos_side, "type": "STOP_MARKET", "triggerPrice": sl_price,
            "quantity": qty, "clientAlgoId": f"SL_{trade_id}"
        })
        binance_request("POST", "/fapi/v1/algoOrder", {
            "algoType": "CONDITIONAL", "symbol": symbol, "side": exit_side,
            "positionSide": pos_side, "type": "TAKE_PROFIT_MARKET", "triggerPrice": tp_price,
            "quantity": qty, "clientAlgoId": f"TP_{trade_id}"
        })

        print(f"BASARILI: {trade_id} ({qty} {symbol}) ve SL/TP emirleri acildi", flush=True)
        return jsonify({"status": "success", "message": f"{trade_id} islemi acildi"})
    except Exception as e:
        print(f"BINANCE HATASI: {str(e)}", flush=True)
        return jsonify({"status": "error", "message": str(e)}), 400

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=int(os.environ.get("PORT", 5000)))
