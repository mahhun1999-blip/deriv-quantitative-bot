import requests, json, time
import websocket
import pandas as pd
import numpy as np
from datetime import datetime, timezone

# ============================================
#  TELEGRAM
# ============================================
import requests as _requests
TELEGRAM_BOT_TOKEN = "8388999841:AAFcmpjx62Gb35upRxrJJlfpuMa1RwIcH80"
TELEGRAM_CHAT_ID   = "5157303415"

def telegram(msg):
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        r = _requests.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": msg}, timeout=5)
        if r.status_code != 200:
            print(f"telegram non-200: {r.status_code} {r.text[:120]}")
    except Exception as e:
        print(f"telegram error: {e}")



# ============================================
#  CONFIG — only these two are needed
# ============================================
API_TOKEN = "pat_f3a58d25d3a4d26cbcc31acd37f64c24e1c1519af85b2afb17e6fb1d0b344523"
APP_ID    = "34m9aVdkk3vcExDx05bna"

SYMBOLS = {
    "frxXAUUSD": "gold_sweep",
    "frxGBPUSD": "london_sweep_fvg",
}
RISK_BASE   = 0.005
RISK_A_PLUS = 0.006
MULTIPLIER  = 100
DAILY_LOSS  = 0.02

BASE = "https://api.derivws.com"
HDRS = {
    "Deriv-App-ID": APP_ID,
    "Authorization": f"Bearer {API_TOKEN}",
    "Content-Type": "application/json",
}

# ============================================
#  STEP 1 — list accounts and pick demo
# ============================================
def pick_demo_account():
    url = f"{BASE}/trading/v1/options/accounts"
    print("Fetching account list...")
    r = requests.get(url, headers=HDRS, timeout=10)
    if r.status_code != 200:
        print(f"List accounts failed ({r.status_code}): {r.text}")
        return None
    data = r.json().get("data", [])
    print("Accounts returned:")
    for a in data:
        print(f"  {a}")
    # pick first demo/active
    for a in data:
        if a.get("account_type") == "demo" or str(a.get("account_id","")).startswith("VRTC"):
            return a.get("account_id")
    if data:
        return data[0].get("account_id")
    return None

ACCOUNT_ID = pick_demo_account()
if not ACCOUNT_ID:
    print("Could not find a demo account. Stopping.")
    raise SystemExit

print(f"Using account_id = {ACCOUNT_ID}")


# ============================================
#  DERIV CLIENT
# ============================================
class Deriv:
    def __init__(self):
        self.ws = None
        self.req_id = 0
        self.balance = 0.0
        self.currency = "USD"
        self.loginid = None
        self.last_ping = time.time()
        self.open_contracts = {}   # contract_id -> {'symbol':..., 'direction':..., 'entry':..., 'stake':...}

    def get_ws_url(self):
        url = f"{BASE}/trading/v1/options/accounts/{ACCOUNT_ID}/otp"
        print(f"Requesting OTP for {ACCOUNT_ID}...")
        r = requests.post(url, headers=HDRS, timeout=10)
        if r.status_code != 200:
            print(f"OTP request failed ({r.status_code}): {r.text}")
            return None
        data = r.json().get("data", {})
        ws_url = data.get("url")
        if not ws_url:
            print(f"OTP response missing url: {data}")
            return None
        print("Got authenticated WebSocket URL.")
        return ws_url

    def connect(self):
        ws_url = self.get_ws_url()
        if not ws_url:
            raise RuntimeError("Could not get authenticated WebSocket URL.")
        self.ws = websocket.create_connection(ws_url, timeout=30)
        self.last_ping = time.time()
        print("Connected to Deriv.")

    def send(self, payload):
        self.req_id += 1
        payload["req_id"] = self.req_id
        try:
            self.ws.send(json.dumps(payload))
        except Exception as e:
            print(f"send error: {e}")
            raise
        return self.req_id

    def keepalive(self):
        """Send a ping every 30 s so Deriv doesn't drop us."""
        try:
            if time.time() - self.last_ping > 15:
                self.ws.send(json.dumps({"ping": 1}))
                self.last_ping = time.time()
        except Exception:
            pass

    def reconnect(self):
        """Re-establish the WebSocket with a fresh OTP."""
        try:
            self.ws.close()
        except Exception:
            pass
        print("Reconnecting to Deriv...")
        try:
            self.ws = None
            self.connect()
            self.verify()
            print("Reconnected.")
            return True
        except Exception as e:
            print(f"Reconnect failed: {e}")
            return False

    def recv_until(self, rid, max_wait=8):
        start = time.time()
        while time.time() - start < max_wait:
            try:
                raw = self.ws.recv()
            except Exception as e:
                print(f"recv error: {e}")
                return None
            if not raw:
                continue
            self.last_ping = time.time()
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            # Ignore ping/pong and stream updates
            if "req_id" not in msg:
                continue
            if msg.get("req_id") == rid:
                return msg
        return None

    def verify(self):
        rid = self.send({"balance": 1})
        resp = self.recv_until(rid)
        if resp and "balance" in resp:
            self.balance = float(resp["balance"]["balance"])
            self.currency = resp["balance"]["currency"]
            self.loginid = resp["balance"]["loginid"]
            print(f"Authorized: {self.loginid} | Balance: {self.balance:.2f} {self.currency}")
            return True
        print(f"Auth verification failed: {resp}")
        return False

    def get_candles(self, symbol, count=300, granularity=900):
        self.keepalive()
        rid = self.send({"ticks_history": symbol, "count": count, "end": "latest",
                         "granularity": granularity, "style": "candles"})
        resp = self.recv_until(rid)
        if not resp or "candles" not in resp:
            return pd.DataFrame()
        df = pd.DataFrame(resp["candles"])
        df["time"] = pd.to_datetime(df["epoch"], unit="s")
        df = df.set_index("time")
        return df[["open","high","low","close"]].astype(float)

    def get_balance(self):
        self.keepalive()
        rid = self.send({"balance": 1})
        resp = self.recv_until(rid)
        if resp and "balance" in resp:
            self.balance = float(resp["balance"]["balance"])
        return self.balance

    def has_open_contract(self, symbol):
        self.keepalive()
        rid = self.send({"portfolio": 1})
        resp = self.recv_until(rid)
        if not resp or "portfolio" not in resp:
            return False
        for c in resp["portfolio"].get("contracts", []):
            if c.get("symbol") == symbol and c.get("contract_type") in ("MULTUP","MULTDOWN"):
                return True
        return False

    def place_trade(self, symbol, direction, stake, stop_loss_usd, take_profit_usd):
        """Two-step proposal -> buy for Deriv Multipliers. SL/TP are USD amounts."""
        ctype = "MULTUP" if direction == "long" else "MULTDOWN"
        proposal_req = {
            "proposal": 1,
            "amount": stake,
            "basis": "stake",
            "contract_type": ctype,
            "currency": self.currency,
            "underlying_symbol": symbol,
            "multiplier": 100,
            "limit_order": {
                "stop_loss": stop_loss_usd,
                "take_profit": take_profit_usd,
            },
        }
        rid = self.send(proposal_req)
        resp = self.recv_until(rid, max_wait=15)
        if not resp or "proposal" not in resp:
            print("  Proposal failed: " + str(resp)[:400])
            return None
        proposal_id = resp["proposal"]["id"]
        print("  Proposal ID: " + proposal_id)

        buy_req = {"buy": proposal_id, "price": stake}
        rid2 = self.send(buy_req)
        buy_resp = self.recv_until(rid2, max_wait=20)
        if buy_resp and "buy" in buy_resp:
            b = buy_resp["buy"]
            print("  FILLED contract_id=" + str(b.get("contract_id")) + " price=" + str(b.get("buy_price")))
            try:
                telegram("FILLED " + symbol + " " + direction.upper() + " id=" + str(b.get("contract_id")) + " @ " + str(b.get("buy_price")))
            except Exception as e:
                print("telegram fill alert failed: " + str(e))
            return b
        print("  Buy failed: " + str(buy_resp)[:400])
        return None

    def check_contracts(self):
        """Poll Deriv for status of tracked contracts; alert on close."""
        if not self.open_contracts:
            return
        for cid in list(self.open_contracts.keys()):
            rid = self.send({'proposal_open_contract': 1, 'contract_id': int(cid)})
            resp = self.recv_until(rid, max_wait=8)
            if not resp or 'proposal_open_contract' not in resp:
                continue
            c = resp['proposal_open_contract']
            if c.get('is_sold'):
                info = self.open_contracts.pop(cid)
                profit = float(c.get('profit', 0))
                entry = c.get('entry_spot') or info.get('entry')
                exit_spot = c.get('exit_tick') or c.get('current_spot')
                reason = 'TP' if profit > 0 else 'SL' if profit < 0 else 'CLOSE'
                emoji = '🟢' if profit > 0 else '🔴' if profit < 0 else '⚪'
                msg = (f"{emoji} {info['symbol']} {info['direction'].upper()} closed ({reason})\n"
                       f"Entry: {entry}\n"
                       f"Exit:  {exit_spot}\n"
                       f"P/L:   ${profit:+.2f}")
                print(msg)
                telegram(msg)



# ============================================
#  SIGNAL FUNCTIONS
# ============================================
def compute_atr(df, period=14):
    if len(df) < period + 1:
        return 0
    pc = df["close"].shift(1)
    tr = pd.concat([df["high"]-df["low"],
                    (df["high"]-pc).abs(),
                    (df["low"]-pc).abs()], axis=1).max(axis=1)
    a = tr.rolling(period).mean().iloc[-1]
    return a if not pd.isna(a) else 0

def check_fvg(df, idx, direction):
    if idx < 2 or idx >= len(df)-1:
        return False
    if direction == "long":
        return df["low"].iloc[idx+1] > df["high"].iloc[idx-1]
    else:
        return df["high"].iloc[idx+1] < df["low"].iloc[idx-1]

def latest_session_day(df):
    if df.empty:
        return df
    last = df.index[-1].date()
    return df[df.index.date == last]

def gold_signal(df):
    if df.empty or len(df) < 100:
        return None
    today = latest_session_day(df)
    asian = today[today.index.hour < 6]
    if asian.empty:
        return None
    ah, al = asian["high"].max(), asian["low"].min()
    last = df.iloc[-2]
    direction = None
    ext = None
    if last["low"] < al and last["close"] > al:
        direction, ext = "long", last["low"]
    elif last["high"] > ah and last["close"] < ah:
        direction, ext = "short", last["high"]
    if direction is None:
        return None
    vol_avg = df["tick_volume"].iloc[-20:-1].mean()
    if last["tick_volume"] < vol_avg * 1.2:
        return None
    atr = compute_atr(df.iloc[:-1])
    atr_avg = (df["high"].iloc[-20:-1] - df["low"].iloc[-20:-1]).mean()
    if atr <= 0 or atr < 0.6 * atr_avg:
        return None
    if not check_fvg(df, len(df)-2, direction):
        return None
    entry = last["close"]
    sl_dist = 1.5 * atr
    return {
        "symbol": "frxXAUUSD",
        "direction": direction,
        "entry": entry,
        "sl": ext - sl_dist if direction == "long" else ext + sl_dist,
        "tp": entry + 3.0 * sl_dist if direction == "long" else entry - 3.0 * sl_dist,
        "risk_pct": 0.006 if last["tick_volume"] > 1.5 * vol_avg else 0.005,
    }

def gbpusd_signal(df):
    if df.empty or len(df) < 100:
        return None
    today = latest_session_day(df)
    asian = today[(today.index.hour >= 2) & (today.index.hour < 7)]
    if asian.empty:
        return None
    ah, al = asian["high"].max(), asian["low"].min()
    london = today[(today.index.hour >= 7) & (today.index.hour < 10)]
    if london.empty:
        return None
    direction, ext, sidx = None, None, None
    for i in range(len(london)-1):
        b = london.iloc[i]
        if b["low"] < al and b["close"] > al:
            direction, ext, sidx = "long", b["low"], london.index[i]
            break
        elif b["high"] > ah and b["close"] < ah:
            direction, ext, sidx = "short", b["high"], london.index[i]
            break
    if direction is None:
        return None
    if not check_fvg(df, df.index.get_loc(sidx), direction):
        return None
    atr = compute_atr(df.iloc[:df.index.get_loc(sidx)])
    if atr <= 0:
        return None
    entry = df["close"].iloc[-1]
    sl_dist = 1.5 * atr
    return {
        "symbol": "frxGBPUSD",
        "direction": direction,
        "entry": entry,
        "sl": ext - sl_dist if direction == "long" else ext + sl_dist,
        "tp": entry + 2.5 * sl_dist if direction == "long" else entry - 2.5 * sl_dist,
        "risk_pct": 0.01 if df["tick_volume"].iloc[-1] > 1.5 * df["tick_volume"].iloc[-20:-1].mean() else 0.0075,
    }

def nasdaq_signal(df):
    # Nasdaq (OTC_NDX) not currently tradable via Deriv Multipliers API.
    return None


def main():
    client = Deriv()
    try:
        client.connect()
    except Exception as e:
        print(f"Connection failed: {e}")
        return
    if not client.verify():
        return

    telegram(f"Deriv bot started. Account: {ACCOUNT_ID}")
    print(f"\nDeriv bot started. Symbols: {list(SYMBOLS.keys())}")
    print("Ctrl+C to stop.\n")

    current_day = None
    day_start = client.balance
    halted = False
    last_seen = {}

    while True:
        try:
            if client.ws is None:
                if not client.reconnect():
                    time.sleep(30)
                    continue
            client.keepalive()
            try:
                client.check_contracts()
            except Exception as _e:
                print(f"check_contracts error: {_e}")
            now = datetime.now(timezone.utc)
            today = now.date()
            if today != current_day:
                current_day = today
                day_start = client.get_balance()
                halted = False
                print(f"--- New day {today} | Balance: ${day_start:,.2f} ---")

            eq = client.get_balance()
            if not halted and day_start and eq < day_start*(1-DAILY_LOSS):
                halted = True
                print(f"[{now:%H:%M}] Daily loss limit hit. Halting.")

            for symbol, strat in SYMBOLS.items():
                df = client.get_candles(symbol, 300, 900)
                if df.empty:
                    print(f"  {symbol}: no candles")
                    continue
                last_closed = df.index[-2]
                if last_seen.get(symbol) == last_closed:
                    continue
                last_seen[symbol] = last_closed
                print(f"  {symbol}: new bar {last_closed}")

                if strat == "gold_sweep":
                    sig = gold_signal(df)
                else:
                    sig = gbpusd_signal(df)

                if not sig or halted:
                    continue
                if client.has_open_contract(symbol):
                    continue

                stake = max(1.0, round(eq * sig["risk_pct"], 2))
                print(f"\n[{now:%Y-%m-%d %H:%M}] SIGNAL {symbol} {sig['direction'].upper()}")
                print(f"  Entry ~{sig['entry']:.5f}  SL {sig['sl']:.5f}  TP {sig['tp']:.5f}")
                print(f"  Stake ${stake:.2f}")
                # Always alert on signal detection — even if the order later fails
                try:
                    telegram(f"📡 SIGNAL DETECTED\n"
                             f"{symbol} {sig['direction'].upper()}\n"
                             f"Entry ~{sig['entry']:.5f}\n"
                             f"SL {sig['sl']:.5f}\n"
                             f"TP {sig['tp']:.5f}\n"
                             f"Stake ${stake:.2f}\n"
                             f"Time: {now:%Y-%m-%d %H:%M} UTC")
                except Exception as _e:
                    print(f"telegram signal alert failed: {_e}")
                # Position sizing: risk_amount / (sl_distance * contract_multiplier)
                cfg_local = SYMBOLS[symbol]
                mult = cfg_local.get("contract_multiplier", 100)
                sl_distance = abs(sig["entry"] - sig["sl"])
                if sl_distance <= 0:
                    continue
                lot_size = round(risk_amount / (sl_distance * mult), 2)
                lot_size = max(0.01, lot_size)

                print(f"  Lot size: {lot_size}")
                telegram(f"📊 PLACING ORDER\n{symbol} {sig['direction'].upper()}\nLot: {lot_size}\nEntry ~{sig['entry']:.5f}\nSL {sig['sl']:.5f}\nTP {sig['tp']:.5f}")

                # Convert price-based SL/TP into Deriv Multipliers USD amounts
                stop_loss_usd = round(stake, 2)
                take_profit_usd = round(stake * 2, 2)
                client.place_trade(symbol, sig['direction'], stake, stop_loss_usd, take_profit_usd)

            time.sleep(25)
        except KeyboardInterrupt:
            print("\nStopped.")
            break
        except Exception as e:
            print(f"Loop error: {e}")
            try:
                client.ws.close()
            except Exception:
                pass
            client.ws = None
            time.sleep(10)

    try:
        client.ws.close()
    except Exception:
        pass


if __name__ == "__main__":
    main()
