"""
SOS OI DASHBOARD — option chain for NIFTY / BANKNIFTY
v2 (21 Dec 2026, IST): NIFTY and BANKNIFTY are read from Kite (Zerodha) every 3 min,
using the daily access token shared by sos-kite (/token). NSE blocks this server, so the
old NSE fetch returned empty for every symbol. Other symbols still try NSE.
Needs two variables on this Railway service:
  SOS_KITE_URL         = public address of sos-kite, e.g. https://xxxx.up.railway.app
  TOKEN_SHARE_SECRET   = same value as on sos-kite
New route /api/walls: compact NIFTY walls for the TradingView overlay (CORS open for TradingView).
"""

import os
import math
import time
import json
import threading
from datetime import datetime, timezone, timedelta
from flask import Flask, jsonify, render_template_string

import requests
try:
    import psycopg2
except Exception:
    psycopg2 = None

app = Flask(__name__)

# ─── CONFIG ───
IST = timezone(timedelta(hours=5, minutes=30))
REFRESH_SECONDS = 180  # NSE refreshes ~3 min
STRIKES_AROUND_ATM = 20  # walls and table cover 20 strikes above + 20 below ATM (v2.1: was 10, which hid walls further out)

# ─── NSE SESSION HANDLER ───
class NSEFetcher:
    """Handles NSE cookie/session management and data fetch."""

    BASE = "https://www.nseindia.com"
    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Referer": "https://www.nseindia.com/option-chain",
    }

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update(self.HEADERS)
        self.cookies_set = False
        self.last_cookie_time = 0

    def _set_cookies(self):
        """Visit NSE homepage to get session cookies."""
        now = time.time()
        if self.cookies_set and (now - self.last_cookie_time) < 300:
            return True
        try:
            r = self.session.get(self.BASE, timeout=10)
            if r.status_code == 200:
                self.cookies_set = True
                self.last_cookie_time = now
                return True
        except Exception as e:
            print(f"Cookie fetch failed: {e}")
        return False

    def fetch_option_chain(self, symbol="NIFTY"):
        """Fetch full option chain for symbol."""
        if not self._set_cookies():
            return None

        if symbol in ("NIFTY", "BANKNIFTY", "NIFTY NEXT 50", "NIFTY FINANCIAL SERVICES"):
            url = f"{self.BASE}/api/option-chain-indices?symbol={symbol}"
        else:
            url = f"{self.BASE}/api/option-chain-equities?symbol={symbol}"

        try:
            r = self.session.get(url, timeout=15)
            if r.status_code == 200:
                return r.json()
            elif r.status_code == 403:
                # Reset cookies and retry once
                self.cookies_set = False
                if self._set_cookies():
                    r = self.session.get(url, timeout=15)
                    if r.status_code == 200:
                        return r.json()
        except Exception as e:
            print(f"Fetch failed for {symbol}: {e}")
        return None


nse = NSEFetcher()


# ─── KITE OPTION CHAIN (v2) ───
class KiteChain:
    """Builds an NSE-shaped option chain from Kite quotes, so process_chain() is reused unchanged."""

    API = "https://api.kite.trade"
    UNDERLYINGS = {
        "NIFTY":     {"spot": "NSE:NIFTY 50",   "step": 50},
        "BANKNIFTY": {"spot": "NSE:NIFTY BANK", "step": 100},
    }
    STRIKES_EACH_SIDE = 20   # quote ATM +/- 20 strikes (82 instruments, one call)

    def __init__(self):
        self.base = os.getenv("SOS_KITE_URL", "").rstrip("/")
        self.secret = os.getenv("TOKEN_SHARE_SECRET", "")
        self.token = None
        self.api_key = None
        self.token_time = 0
        self.instr = None          # list of option rows from the NFO dump
        self.instr_day = None
        self.oi_base = {}          # (day, tradingsymbol) -> first OI seen today
        self.last_error = None

    def enabled(self):
        return bool(self.base and self.secret)

    def _auth(self):
        now = time.time()
        if self.token and now - self.token_time < 600:
            return True
        r = requests.get(self.base + "/token", headers={"X-Token-Secret": self.secret}, timeout=10)
        j = r.json() if r.status_code == 200 else {}
        if not j.get("token"):
            self.last_error = "no Kite token from sos-kite: " + str(j.get("error") or r.status_code)
            self.token = None
            return False
        self.token, self.api_key, self.token_time = j["token"], j["api_key"], now
        return True

    def _hdr(self):
        return {"X-Kite-Version": "3", "Authorization": "token %s:%s" % (self.api_key, self.token)}

    def _instruments(self):
        today = datetime.now(IST).date()
        if self.instr is not None and self.instr_day == today:
            return self.instr
        r = requests.get(self.API + "/instruments/NFO", headers=self._hdr(), timeout=30)
        r.raise_for_status()
        rows = []
        lines = r.text.splitlines()
        head = lines[0].split(",")
        ix = {k: i for i, k in enumerate(head)}
        for ln in lines[1:]:
            c = ln.split(",")
            if len(c) != len(head):
                continue
            if c[ix["instrument_type"]] not in ("CE", "PE") or c[ix["name"]].strip('"') not in self.UNDERLYINGS:
                continue
            rows.append({
                "sym": c[ix["tradingsymbol"]], "name": c[ix["name"]].strip('"'),
                "type": c[ix["instrument_type"]], "strike": float(c[ix["strike"]]),
                "expiry": c[ix["expiry"]],
            })
        self.instr, self.instr_day = rows, today
        return rows

    def _quote(self, keys):
        out = {}
        for i in range(0, len(keys), 450):
            part = keys[i:i + 450]
            r = requests.get(self.API + "/quote", params=[("i", k) for k in part], headers=self._hdr(), timeout=15)
            r.raise_for_status()
            out.update(r.json().get("data", {}))
        return out

    def fetch(self, symbol):
        """Return an NSE-shaped dict {'records': {...}} or None."""
        if symbol not in self.UNDERLYINGS or not self.enabled():
            return None
        try:
            if not self._auth():
                return None
            cfg = self.UNDERLYINGS[symbol]
            spot_q = self._quote([cfg["spot"]])
            spot = (spot_q.get(cfg["spot"]) or {}).get("last_price")
            if not spot:
                self.last_error = "no spot quote"
                return None
            today = datetime.now(IST).date()
            opts = [o for o in self._instruments() if o["name"] == symbol and o["expiry"] >= today.isoformat()]
            if not opts:
                self.last_error = "no option instruments"
                return None
            exp = min(o["expiry"] for o in opts)
            step = cfg["step"]
            atm = round(spot / step) * step
            near = [o for o in opts if o["expiry"] == exp and abs(o["strike"] - atm) <= step * self.STRIKES_EACH_SIDE]
            q = self._quote(["NFO:" + o["sym"] for o in near])
            exp_txt = datetime.strptime(exp, "%Y-%m-%d").strftime("%d-%b-%Y")
            by_strike = {}
            for o in near:
                d = q.get("NFO:" + o["sym"]) or {}
                oi = d.get("oi") or 0
                key = (today, o["sym"])
                if key not in self.oi_base and oi:
                    self.oi_base[key] = oi          # first OI seen today = baseline for change
                row = by_strike.setdefault(o["strike"], {"strikePrice": o["strike"], "expiryDate": exp_txt})
                row[o["type"]] = {
                    "openInterest": oi,
                    "changeinOpenInterest": oi - self.oi_base.get(key, oi),
                    "impliedVolatility": 0,
                    "lastPrice": d.get("last_price") or 0,
                    "totalTradedVolume": d.get("volume") or 0,
                }
            self.last_error = None
            return {"records": {"underlyingValue": spot, "expiryDates": [exp_txt],
                                "data": [by_strike[k] for k in sorted(by_strike)]}}
        except Exception as e:
            self.last_error = "kite: " + str(e)[:200]
            if "403" in str(e) or "401" in str(e):
                self.token = None          # refused token: fetch a fresh one from sos-kite next cycle
            return None


kite_chain = KiteChain()

# wall-shift memory for /api/walls
walls_state = {}

# ─── DATA CACHE ───
SYMBOLS = {
    "NIFTY":      {"type": "index", "step": 50},
    "BANKNIFTY":  {"type": "index", "step": 100},
    "FINNIFTY":   {"type": "index", "step": 50},
    "MIDCPNIFTY": {"type": "index", "step": 25},
    "SENSEX":     {"type": "index", "step": 100},
    "RELIANCE":   {"type": "equity", "step": 20},
    "HDFCBANK":   {"type": "equity", "step": 20},
    "INFY":       {"type": "equity", "step": 20},
    "TCS":        {"type": "equity", "step": 50},
    "ICICIBANK":  {"type": "equity", "step": 20},
    "SBIN":       {"type": "equity", "step": 10},
    "TATAMOTORS": {"type": "equity", "step": 10},
    "BAJFINANCE": {"type": "equity", "step": 100},
    "ITC":        {"type": "equity", "step": 10},
    "TATASTEEL":  {"type": "equity", "step": 5},
}
cache = {sym: {"data": None, "timestamp": None, "error": None} for sym in SYMBOLS}
cache_lock = threading.Lock()


def process_chain(raw, symbol):
    """Extract actionable OI data from raw NSE response."""
    if not raw or "records" not in raw:
        return None

    records = raw["records"]
    data = records.get("data", [])
    spot = records.get("underlyingValue", 0)
    expiry_dates = records.get("expiryDates", [])
    nearest_expiry = expiry_dates[0] if expiry_dates else ""

    # Filter to nearest expiry
    filtered = [d for d in data if d.get("expiryDate") == nearest_expiry]

    step = SYMBOLS.get(symbol, {}).get("step", 50)
    atm = round(spot / step) * step

    strikes = []
    total_ce_oi = 0
    total_pe_oi = 0
    total_ce_chg = 0
    total_pe_chg = 0
    max_ce_oi = 0
    max_pe_oi = 0
    max_ce_oi_strike = 0
    max_pe_oi_strike = 0

    for row in filtered:
        sp = row.get("strikePrice", 0)
        if abs(sp - atm) > step * STRIKES_AROUND_ATM:
            continue

        ce = row.get("CE", {})
        pe = row.get("PE", {})

        ce_oi = ce.get("openInterest", 0) or 0
        pe_oi = pe.get("openInterest", 0) or 0
        ce_chg_oi = ce.get("changeinOpenInterest", 0) or 0
        pe_chg_oi = pe.get("changeinOpenInterest", 0) or 0
        ce_iv = ce.get("impliedVolatility", 0) or 0
        pe_iv = pe.get("impliedVolatility", 0) or 0
        ce_ltp = ce.get("lastPrice", 0) or 0
        pe_ltp = pe.get("lastPrice", 0) or 0
        ce_vol = ce.get("totalTradedVolume", 0) or 0
        pe_vol = pe.get("totalTradedVolume", 0) or 0

        total_ce_oi += ce_oi
        total_pe_oi += pe_oi
        total_ce_chg += ce_chg_oi
        total_pe_chg += pe_chg_oi

        if ce_oi > max_ce_oi:
            max_ce_oi = ce_oi
            max_ce_oi_strike = sp
        if pe_oi > max_pe_oi:
            max_pe_oi = pe_oi
            max_pe_oi_strike = sp

        is_atm = sp == atm

        strikes.append({
            "strike": sp,
            "is_atm": is_atm,
            "ce_oi": ce_oi,
            "pe_oi": pe_oi,
            "ce_chg_oi": ce_chg_oi,
            "pe_chg_oi": pe_chg_oi,
            "ce_iv": round(ce_iv, 1),
            "pe_iv": round(pe_iv, 1),
            "ce_ltp": round(ce_ltp, 2),
            "pe_ltp": round(pe_ltp, 2),
            "ce_vol": ce_vol,
            "pe_vol": pe_vol,
        })

    strikes.sort(key=lambda x: x["strike"])

    # PCR
    pcr = round(total_pe_oi / total_ce_oi, 2) if total_ce_oi > 0 else 0

    # Max Pain calculation
    max_pain = compute_max_pain(filtered)

    # OI-based support/resistance
    # Highest PE OI = support (writers don't want price below)
    # Highest CE OI = resistance (writers don't want price above)

    # Directional signal from OI change
    # Fresh PE writing (positive chg, price stable/up) = bullish
    # Fresh CE writing (positive chg, price stable/down) = bearish
    # CE unwinding (negative chg) on up move = short covering = bullish continuation
    # PE unwinding (negative chg) on down move = short covering = bearish continuation

    signal = "NEUTRAL"
    if pcr > 1.2:
        signal = "BULLISH (heavy PE writing)"
    elif pcr < 0.7:
        signal = "BEARISH (heavy CE writing)"
    elif total_pe_chg > 0 and total_ce_chg < 0:
        signal = "BULLISH (PE build + CE unwind)"
    elif total_ce_chg > 0 and total_pe_chg < 0:
        signal = "BEARISH (CE build + PE unwind)"

    return {
        "symbol": symbol,
        "spot": spot,
        "atm": atm,
        "expiry": nearest_expiry,
        "pcr": pcr,
        "max_pain": max_pain,
        "signal": signal,
        "ce_wall": max_ce_oi_strike,
        "ce_wall_oi": max_ce_oi,
        "pe_wall": max_pe_oi_strike,
        "pe_wall_oi": max_pe_oi,
        "total_ce_oi": total_ce_oi,
        "total_pe_oi": total_pe_oi,
        "total_ce_chg": total_ce_chg,
        "total_pe_chg": total_pe_chg,
        "strikes": strikes,
    }


def compute_max_pain(data):
    """Max pain = strike where total payout to option buyers is minimized."""
    strike_prices = set()
    for row in data:
        strike_prices.add(row.get("strikePrice", 0))

    if not strike_prices:
        return 0

    min_pain = float("inf")
    max_pain_strike = 0

    for test_strike in sorted(strike_prices):
        total_pain = 0
        for row in data:
            sp = row.get("strikePrice", 0)
            ce_oi = row.get("CE", {}).get("openInterest", 0) or 0
            pe_oi = row.get("PE", {}).get("openInterest", 0) or 0

            if test_strike > sp:
                total_pain += (test_strike - sp) * ce_oi
            if test_strike < sp:
                total_pain += (sp - test_strike) * pe_oi

        if total_pain < min_pain:
            min_pain = total_pain
            max_pain_strike = test_strike

    return max_pain_strike


def _track_walls(sym, d):
    """Remember when each wall last moved, and where it was before."""
    now = datetime.now(IST).strftime("%H:%M")
    st = walls_state.setdefault(sym, {"ce": None, "pe": None, "ce_prev": None, "pe_prev": None,
                                      "ce_since": now, "pe_since": now, "day": datetime.now(IST).date()})
    if st["day"] != datetime.now(IST).date():
        st.update({"ce": None, "pe": None, "ce_prev": None, "pe_prev": None, "day": datetime.now(IST).date()})
    for side in ("ce", "pe"):
        w = d.get(side + "_wall")
        if st[side] is None:
            st[side], st[side + "_since"] = w, now
        elif w != st[side]:
            st[side + "_prev"], st[side], st[side + "_since"] = st[side], w, now


def refresh_data():
    """Background thread: fetch and cache data every 3 min."""
    while True:
        for sym in SYMBOLS:
            try:
                src = "kite" if (sym in KiteChain.UNDERLYINGS and kite_chain.enabled()) else "nse"
                raw = kite_chain.fetch(sym) if src == "kite" else nse.fetch_option_chain(sym)
                if raw:
                    processed = process_chain(raw, sym)
                    if processed:
                        processed["source"] = src
                        _track_walls(sym, processed)
                        with cache_lock:
                            cache[sym]["data"] = processed
                            cache[sym]["timestamp"] = datetime.now(IST).strftime("%H:%M:%S")
                            cache[sym]["date"] = datetime.now(IST).strftime("%Y-%m-%d")
                            cache[sym]["error"] = None
                    else:
                        with cache_lock:
                            cache[sym]["error"] = "Parse failed"
                else:
                    with cache_lock:
                        cache[sym]["error"] = (kite_chain.last_error or "Kite returned empty") if src == "kite" else "NSE returned empty"
            except Exception as e:
                with cache_lock:
                    cache[sym]["error"] = str(e)
            time.sleep(2)  # small gap between symbols

        time.sleep(REFRESH_SECONDS)


# ─── ROUTES ───
@app.route("/")
def dashboard():
    return render_template_string(DASHBOARD_HTML)


@app.route("/api/data")
def api_data():
    with cache_lock:
        return jsonify(cache)



@app.route("/api/walls")
def api_walls():
    """Compact walls for the TradingView overlay feed. ?symbol=NIFTY (default)."""
    from flask import request
    sym = request.args.get("symbol", "NIFTY").upper()
    with cache_lock:
        e = dict(cache.get(sym) or {})
    d = e.get("data") or {}
    st = walls_state.get(sym, {})
    today = datetime.now(IST).strftime("%Y-%m-%d")
    # stale = last good read is not from today, or the latest read failed (e.g. Kite login not done today)
    stale = bool(e.get("error")) or e.get("date") != today
    out = {
        "symbol": sym, "time_ist": e.get("timestamp"), "date_ist": e.get("date"), "stale": stale, "error": e.get("error"),
        "source": d.get("source"), "spot": d.get("spot"), "expiry": d.get("expiry"),
        "ce_wall": d.get("ce_wall"), "ce_wall_oi": d.get("ce_wall_oi"),
        "pe_wall": d.get("pe_wall"), "pe_wall_oi": d.get("pe_wall_oi"),
        "max_pain": d.get("max_pain"), "pcr": d.get("pcr"), "signal": d.get("signal"),
        "ce_prev": st.get("ce_prev"), "pe_prev": st.get("pe_prev"),
        "ce_since": st.get("ce_since"), "pe_since": st.get("pe_since"),
    }
    resp = jsonify(out)
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/oc_count")
def oc_count():
    """Row counts + last timestamp for the option-chain recorder tables.
    Confirms cas_watch v2 is actually writing. IST timestamps."""
    if psycopg2 is None:
        return jsonify({"error": "psycopg2 not installed"}), 500
    url = os.getenv("DATABASE_URL")
    if not url:
        return jsonify({"error": "DATABASE_URL not set on this service"}), 500
    out = {}
    try:
        conn = psycopg2.connect(url)
        conn.autocommit = True
        with conn.cursor() as cur:
            for tbl in ("oc_meta", "oc_chain", "cas_snapshots"):
                try:
                    cur.execute("SELECT count(*), max(snap_ts) FROM " + tbl)
                    n, last = cur.fetchone()
                    ist = None
                    if last is not None:
                        ist = (last.astimezone(timezone(timedelta(hours=5, minutes=30)))
                               .strftime("%Y-%m-%d %H:%M:%S IST"))
                    out[tbl] = {"rows": n, "last": ist}
                except Exception as e:
                    out[tbl] = {"error": str(e)[:120]}
            try:
                cur.execute("SELECT symbol, count(*) FROM oc_chain GROUP BY symbol ORDER BY 2 DESC")
                out["oc_chain_by_symbol"] = {r[0]: r[1] for r in cur.fetchall()}
            except Exception:
                pass
            try:
                cur.execute("SELECT count(DISTINCT snap_ts::date) FROM oc_chain")
                out["oc_chain_distinct_days"] = cur.fetchone()[0]
            except Exception:
                pass
        conn.close()
    except Exception as e:
        return jsonify({"error": "db connect: " + str(e)[:200]}), 500
    return jsonify(out)


@app.route("/health")
def health():
    return "ok"

@app.route("/api/confirm", methods=["POST"])
def api_confirm():
    from flask import request
    payload = request.get_json(force=True, silent=True) or {}
    symbol = payload.get("symbol", "NIFTY").upper()
    direction = payload.get("direction", "").upper()
    strike = payload.get("strike")

    with cache_lock:
        entry = cache.get(symbol, {})
        data = entry.get("data")
        ts = entry.get("timestamp")

    if not data:
        return jsonify({
            "verdict": "NO_DATA",
            "reason": f"No OI data available for {symbol}",
            "timestamp": ts,
        })

    pcr = data["pcr"]
    signal = data["signal"]
    ce_wall = data["ce_wall"]
    pe_wall = data["pe_wall"]
    max_pain = data["max_pain"]
    spot = data["spot"]

    confirmed = None
    reason = ""

    if direction == "CE":
        if "BEARISH" in signal:
            confirmed = False
            reason = f"OI signal is {signal} against a CE entry"
        elif pcr < 0.7:
            confirmed = False
            reason = f"PCR {pcr} shows CE-heavy writing, against CE buy"
        elif strike and ce_wall and strike >= ce_wall:
            confirmed = False
            reason = f"Strike {strike} at/above CE wall {ce_wall} (resistance)"
        else:
            confirmed = True
            reason = f"OI signal {signal}, PCR {pcr} does not contradict CE"

    elif direction == "PE":
        if "BULLISH" in signal:
            confirmed = False
            reason = f"OI signal is {signal} against a PE entry"
        elif pcr > 1.3:
            confirmed = False
            reason = f"PCR {pcr} shows PE-heavy writing, against PE buy"
        elif strike and pe_wall and strike <= pe_wall:
            confirmed = False
            reason = f"Strike {strike} at/below PE wall {pe_wall} (support)"
        else:
            confirmed = True
            reason = f"OI signal {signal}, PCR {pcr} does not contradict PE"

    else:
        return jsonify({"verdict": "INVALID", "reason": "direction must be CE or PE"})

    return jsonify({
        "verdict": "CONFIRMED" if confirmed else "CONFLICT",
        "reason": reason,
        "symbol": symbol,
        "direction": direction,
        "strike": strike,
        "spot": spot,
        "pcr": pcr,
        "oi_signal": signal,
        "ce_wall": ce_wall,
        "pe_wall": pe_wall,
        "max_pain": max_pain,
        "data_timestamp": ts,
    })

# ─── DASHBOARD HTML ───
DASHBOARD_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>SOS OI Dashboard</title>
<style>
* { margin: 0; padding: 0; box-sizing: border-box; }
body {
    background: #1A1816;
    color: #e8e2d8;
    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', monospace;
    font-size: 13px;
    padding: 8px;
}
.header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 8px 0;
    border-bottom: 1px solid #3a3630;
    margin-bottom: 8px;
}
.header h1 {
    font-size: 14px;
    color: #C4A882;
    font-weight: 600;
    letter-spacing: 1px;
}
.tabs {
    display: flex;
    gap: 4px;
    margin-bottom: 8px;
    flex-wrap: wrap;
}
.tab {
    padding: 6px 16px;
    background: #2a2622;
    border: 1px solid #3a3630;
    color: #9a9590;
    cursor: pointer;
    font-size: 12px;
    border-radius: 2px;
}
.tab.active {
    background: #3a3630;
    color: #C4A882;
    border-color: #C4A882;
}
.summary {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 6px;
    margin-bottom: 10px;
}
.stat {
    background: #2a2622;
    padding: 8px;
    border-radius: 2px;
    text-align: center;
}
.stat-label {
    font-size: 10px;
    color: #9a9590;
    text-transform: uppercase;
    letter-spacing: 0.5px;
}
.stat-value {
    font-size: 16px;
    font-weight: 700;
    margin-top: 2px;
}
.signal-box {
    background: #2a2622;
    padding: 10px;
    margin-bottom: 10px;
    border-left: 3px solid #C4A882;
    border-radius: 2px;
}
.signal-label { font-size: 10px; color: #9a9590; }
.signal-value { font-size: 14px; font-weight: 700; margin-top: 2px; }
.walls {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 6px;
    margin-bottom: 10px;
}
.wall {
    padding: 8px;
    border-radius: 2px;
    text-align: center;
}
.wall-ce { background: #3d2020; }
.wall-pe { background: #1e3d20; }
.wall-label { font-size: 10px; color: #9a9590; }
.wall-strike { font-size: 18px; font-weight: 700; }
.wall-oi { font-size: 11px; color: #9a9590; }

table {
    width: 100%;
    border-collapse: collapse;
    font-size: 11px;
}
th {
    background: #2a2622;
    color: #C4A882;
    padding: 6px 4px;
    text-align: right;
    font-weight: 600;
    font-size: 10px;
    position: sticky;
    top: 0;
    z-index: 1;
}
th.strike-col { text-align: center; }
td {
    padding: 5px 4px;
    text-align: right;
    border-bottom: 1px solid #2a2622;
}
td.strike-col {
    text-align: center;
    font-weight: 700;
    color: #C4A882;
    background: #2a2622;
}
tr.atm-row { background: #2a2a1e; }
tr.atm-row td.strike-col { background: #C4A882; color: #1A1816; }
.oi-bar {
    display: inline-block;
    height: 8px;
    border-radius: 1px;
    vertical-align: middle;
}
.ce-bar { background: #d9534f; }
.pe-bar { background: #4cc46a; }
.chg-pos { color: #4cc46a; }
.chg-neg { color: #d9534f; }
.table-wrap {
    max-height: 50vh;
    overflow-y: auto;
    border: 1px solid #2a2622;
    border-radius: 2px;
}
.refresh-info {
    font-size: 10px;
    color: #666;
}
.bullish { color: #4cc46a; }
.bearish { color: #d9534f; }
.neutral { color: #C4A882; }
.loading {
    text-align: center;
    padding: 40px;
    color: #666;
}
</style>
</head>
<body>
<div class="header">
    <h1>SOS OI DASHBOARD</h1>
    <span class="refresh-info" id="ts">loading...</span>
</div>
<div class="tabs">
  <div class="tab active" onclick="switchTab('NIFTY')">NIFTY</div>
    <div class="tab" onclick="switchTab('BANKNIFTY')">BNIFTY</div>
    <div class="tab" onclick="switchTab('FINNIFTY')">FINNIFTY</div>
    <div class="tab" onclick="switchTab('RELIANCE')">RIL</div>
    <div class="tab" onclick="switchTab('HDFCBANK')">HDFC</div>
    <div class="tab" onclick="switchTab('INFY')">INFY</div>
    <div class="tab" onclick="switchTab('TCS')">TCS</div>
    <div class="tab" onclick="switchTab('ICICIBANK')">ICICI</div>
    <div class="tab" onclick="switchTab('SBIN')">SBIN</div>
    <div class="tab" onclick="switchTab('TATAMOTORS')">TATAMTR</div>
    <div class="tab" onclick="switchTab('BAJFINANCE')">BAJFIN</div>
    <div class="tab" onclick="switchTab('ITC')">ITC</div>
    <div class="tab" onclick="switchTab('TATASTEEL')">TSTEEL</div>
    <div class="tab" onclick="switchTab('MIDCPNIFTY')">MIDCP</div>
    <div class="tab" onclick="switchTab('SENSEX')">SENSEX</div>
</div>
<div id="content"><div class="loading">Fetching NSE data...</div></div>

<script>
let current = 'NIFTY';
let allData = {};

function switchTab(sym) {
    current = sym;
    document.querySelectorAll('.tab').forEach(t => {
        t.classList.toggle('active', t.textContent === sym);
    });
    renderSymbol();
}

function fmt(n) {
    if (n >= 10000000) return (n/10000000).toFixed(2) + ' Cr';
    if (n >= 100000) return (n/100000).toFixed(2) + ' L';
    if (n >= 1000) return (n/1000).toFixed(1) + 'K';
    return n;
}

function renderSymbol() {
    let c = allData[current];
    if (!c || !c.data) {
        document.getElementById('content').innerHTML =
            '<div class="loading">' + (c && c.error ? c.error : 'Waiting for data...') + '</div>';
        return;
    }
    let d = c.data;
    let maxOI = 0;
    d.strikes.forEach(s => { maxOI = Math.max(maxOI, s.ce_oi, s.pe_oi); });

    let sigClass = d.signal.includes('BULLISH') ? 'bullish' : d.signal.includes('BEARISH') ? 'bearish' : 'neutral';

    let html = `
    <div class="summary">
        <div class="stat"><div class="stat-label">Spot</div><div class="stat-value">${d.spot.toFixed(1)}</div></div>
        <div class="stat"><div class="stat-label">ATM</div><div class="stat-value">${d.atm}</div></div>
        <div class="stat"><div class="stat-label">PCR</div><div class="stat-value ${d.pcr > 1 ? 'bullish' : d.pcr < 0.8 ? 'bearish' : 'neutral'}">${d.pcr}</div></div>
        <div class="stat"><div class="stat-label">Max Pain</div><div class="stat-value">${d.max_pain}</div></div>
    </div>
    <div class="signal-box">
        <div class="signal-label">OI SIGNAL</div>
        <div class="signal-value ${sigClass}">${d.signal}</div>
    </div>
    <div class="walls">
        <div class="wall wall-ce">
            <div class="wall-label">CE WALL (resistance)</div>
            <div class="wall-strike">${d.ce_wall}</div>
            <div class="wall-oi">OI: ${fmt(d.ce_wall_oi)}</div>
        </div>
        <div class="wall wall-pe">
            <div class="wall-label">PE WALL (support)</div>
            <div class="wall-strike">${d.pe_wall}</div>
            <div class="wall-oi">OI: ${fmt(d.pe_wall_oi)}</div>
        </div>
    </div>
    <div class="walls">
        <div class="stat"><div class="stat-label">CE OI Chg</div><div class="stat-value ${d.total_ce_chg > 0 ? 'bearish' : 'bullish'}">${fmt(d.total_ce_chg)}</div></div>
        <div class="stat"><div class="stat-label">PE OI Chg</div><div class="stat-value ${d.total_pe_chg > 0 ? 'bullish' : 'bearish'}">${fmt(d.total_pe_chg)}</div></div>
    </div>
    <div class="table-wrap" style="margin-top:8px">
    <table>
        <tr>
            <th>OI</th><th>Chg</th><th>IV</th><th>LTP</th>
            <th class="strike-col">STRIKE</th>
            <th>LTP</th><th>IV</th><th>Chg</th><th>OI</th>
        </tr>`;

    d.strikes.forEach(s => {
        let ceBar = maxOI > 0 ? Math.round(s.ce_oi / maxOI * 40) : 0;
        let peBar = maxOI > 0 ? Math.round(s.pe_oi / maxOI * 40) : 0;
        let ceChgCls = s.ce_chg_oi > 0 ? 'chg-neg' : s.ce_chg_oi < 0 ? 'chg-pos' : '';
        let peChgCls = s.pe_chg_oi > 0 ? 'chg-pos' : s.pe_chg_oi < 0 ? 'chg-neg' : '';
        let rowCls = s.is_atm ? 'atm-row' : '';

        html += `<tr class="${rowCls}">
            <td>${fmt(s.ce_oi)} <span class="oi-bar ce-bar" style="width:${ceBar}px"></span></td>
            <td class="${ceChgCls}">${fmt(s.ce_chg_oi)}</td>
            <td>${s.ce_iv}</td>
            <td>${s.ce_ltp}</td>
            <td class="strike-col">${s.strike}</td>
            <td>${s.pe_ltp}</td>
            <td>${s.pe_iv}</td>
            <td class="${peChgCls}">${fmt(s.pe_chg_oi)}</td>
            <td><span class="oi-bar pe-bar" style="width:${peBar}px"></span> ${fmt(s.pe_oi)}</td>
        </tr>`;
    });

    html += '</table></div>';
    document.getElementById('content').innerHTML = html;
    document.getElementById('ts').textContent =
        d.expiry + ' · updated ' + c.timestamp;
}

async function fetchData() {
    try {
        let r = await fetch('/api/data');
        allData = await r.json();
        renderSymbol();
    } catch(e) {
        document.getElementById('content').innerHTML =
            '<div class="loading">Fetch error — retrying...</div>';
    }
}

fetchData();
setInterval(fetchData, 30000);  // poll server every 30s
</script>
</body>
</html>
"""

# ─── START ───
if __name__ == "__main__":
    t = threading.Thread(target=refresh_data, daemon=True)
    t.start()
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
