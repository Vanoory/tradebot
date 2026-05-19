"""
╔══════════════════════════════════════════════════════════════════════╗
║        APEX-X1 Paper Trading Bot — BingX Public API + Telegram       ║
║        Реальные цены BingX · Виртуальный счёт · API ключ не нужен   ║
╚══════════════════════════════════════════════════════════════════════╝

ЗАПУСК:
  1. pip install -r requirements.txt
  2. cp .env.example .env  →  заполни только TG_BOT_TOKEN и TG_CHAT_ID
  3. python bot.py
  4. В Telegram: /start

КАК РАБОТАЕТ:
  Цены и свечи берутся с реального публичного API BingX (без ключа).
  Все ордера, баланс и позиции — виртуальные, живут в памяти бота.
  Поведение идентично реальному: авто-плечо, SL/TP1/TP2, трейлинг.

АВТО-ПЛЕЧО:
  risk_usd  = balance * RISK_PCT          — сколько $ теряем при стопе
  qty       = risk_usd / (price*STOP_PCT) — объём в монетах
  leverage  = ceil(qty * price / balance) — минимальное нужное плечо
"""

import asyncio
import csv
import logging
import math
import os
import random
import time
from datetime import datetime, timedelta
from threading import Event, Thread

import pandas as pd
import requests
from dotenv import load_dotenv
from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import Application, CommandHandler, ContextTypes

# ─── Env ─────────────────────────────────────────────────────────────────────
load_dotenv()
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID   = os.getenv("TG_CHAT_ID", "")
BASE_URL     = "https://open-api.bingx.com"

# ══════════════════════════════════════════════════════════════════════════════
# ПАРАМЕТРЫ — редактируй здесь
# ══════════════════════════════════════════════════════════════════════════════
VIRTUAL_BALANCE  = 100.0   # стартовый виртуальный баланс в USDT
RISK_PCT         = 0.10     # % от баланса, который теряем при срабатывании стопа
STOP_PCT         = 0.10     # расстояние стопа от входа (0.10 = 10%)
TP1_PCT          = 0.15     # тейк-профит 1
TP2_PCT          = 0.25     # тейк-профит 2
TP1_CLOSE_RATIO  = 0.50     # закрыть 50% позиции на TP1
TRAILING_PCT     = 0.08     # трейлинг активируется при +8% движении
MAX_DAILY_LOSS   = 0.30     # дневной лимит потерь
MAX_POSITIONS    = 5        # макс. открытых позиций одновременно
MAX_LEVERAGE     = 20       # потолок плеча
TAKER_FEE        = 0.00075
TIMEFRAME        = "15m"
KLINES_LIMIT     = 60
# ══════════════════════════════════════════════════════════════════════════════

SYMBOLS = [
    "BTC-USDT", "ETH-USDT", "SOL-USDT", "BNB-USDT",
    "DOGE-USDT", "AVAX-USDT", "XRP-USDT", "LTC-USDT",
]
PRIMARY_SYMBOLS = {"BTC-USDT", "ETH-USDT", "SOL-USDT"}

FALLBACK_LOT = {
    "BTC-USDT":  {"step": 0.001,  "min": 0.001},
    "ETH-USDT":  {"step": 0.01,   "min": 0.01},
    "SOL-USDT":  {"step": 0.1,    "min": 0.1},
    "BNB-USDT":  {"step": 0.01,   "min": 0.01},
    "DOGE-USDT": {"step": 10.0,   "min": 10.0},
    "AVAX-USDT": {"step": 0.1,    "min": 0.1},
    "XRP-USDT":  {"step": 1.0,    "min": 1.0},
    "LTC-USDT":  {"step": 0.1,    "min": 0.1},
}

# ─── Виртуальный счёт ────────────────────────────────────────────────────────
virtual_balance   = VIRTUAL_BALANCE   # свободная маржа

# ─── Состояние ────────────────────────────────────────────────────────────────
trading_active    = False
stop_event        = Event()
open_positions    = {}      # {symbol: pos_dict}
day_start_balance = None
trade_history     = []
contract_info     = {}
bot_app           = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("error.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger("apex")


# ══════════════════════════════════════════════════════════════════════════════
# ПУБЛИЧНЫЙ API BINGX (без авторизации, без ключей)
# ══════════════════════════════════════════════════════════════════════════════

def _pub(path: str, params: dict = None, retries: int = 3):
    """GET-запрос к публичному (неаутентифицированному) эндпоинту BingX."""
    url = BASE_URL + path
    for attempt in range(retries):
        try:
            r = requests.get(url, params=params or {}, timeout=10)
            data = r.json()
            if data.get("code") == 0:
                return data.get("data", {})
            log.warning(f"API {path}: {data.get('msg')} (try {attempt+1})")
            time.sleep(2)
        except requests.exceptions.RequestException as e:
            log.error(f"Network {path}: {e} (try {attempt+1})")
            time.sleep(2)
    log.error(f"All retries failed: {path}")
    return {}


def get_price(symbol: str) -> float:
    data = _pub("/openApi/swap/v2/quote/price", {"symbol": symbol})
    try:
        return float(data.get("price", 0))
    except Exception:
        return 0.0


def get_klines(symbol: str, interval: str = "15m", limit: int = 60) -> pd.DataFrame:
    data = _pub("/openApi/swap/v3/quote/klines",
                {"symbol": symbol, "interval": interval, "limit": limit})
    if not data:
        return pd.DataFrame()
    try:
        df = pd.DataFrame(data, columns=["time", "open", "high", "low", "close", "volume"])
        for c in ["open", "high", "low", "close", "volume"]:
            df[c] = pd.to_numeric(df[c])
        df["time"] = pd.to_datetime(df["time"], unit="ms")
        return df.sort_values("time").reset_index(drop=True)
    except Exception as e:
        log.error(f"klines {symbol}: {e}")
        return pd.DataFrame()


def fetch_contract_info():
    """Загрузить шаг объёма и мин. qty из публичного эндпоинта."""
    data = _pub("/openApi/swap/v2/quote/contracts", {})
    contracts = data if isinstance(data, list) else data.get("contracts", [])
    for c in contracts:
        sym = c.get("symbol", "")
        if sym in SYMBOLS:
            fb = FALLBACK_LOT.get(sym, {"step": 0.001, "min": 0.001})
            contract_info[sym] = {
                "step": float(c.get("quantityStep", fb["step"])),
                "min":  float(c.get("minQty",       fb["min"])),
            }
    log.info(f"Contract info: {list(contract_info.keys())}")


def lot(symbol: str) -> dict:
    return contract_info.get(symbol, FALLBACK_LOT.get(symbol, {"step": 0.001, "min": 0.001}))


# ══════════════════════════════════════════════════════════════════════════════
# ВИРТУАЛЬНЫЙ СЧЁТ — имитация ордеров и баланса
# ══════════════════════════════════════════════════════════════════════════════

def virt_get_balance() -> float:
    """Свободная маржа = баланс минус маржа в открытых позициях."""
    used_margin = sum(p["margin"] for p in open_positions.values())
    return max(0.0, virtual_balance - used_margin)


def virt_get_equity() -> float:
    """Эквити = баланс + нереализованный PnL всех позиций."""
    unrealized = 0.0
    for sym, pos in open_positions.items():
        pr = get_price(sym)
        if pr > 0:
            if pos["side"] == "LONG":
                unrealized += (pr - pos["entry"]) * pos["qty"]
            else:
                unrealized += (pos["entry"] - pr) * pos["qty"]
    return virtual_balance + unrealized


def virt_open(symbol: str, qty: float, entry: float, leverage: int) -> bool:
    """Проверить и зарезервировать маржу при открытии позиции."""
    global virtual_balance
    margin = qty * entry / leverage
    if margin > virt_get_balance():
        log.warning(f"[VIRT] Недостаточно маржи для {symbol}: нужно ${margin:.2f}")
        return False
    return True


def virt_close(symbol: str, exit_price: float) -> float:
    """
    Закрыть виртуальную позицию:
    вернуть маржу + PnL - комиссию на выход.
    Возвращает реализованный net PnL.
    """
    global virtual_balance
    pos = open_positions.get(symbol)
    if not pos:
        return 0.0
    qty    = pos["qty"]
    entry  = pos["entry"]
    lev    = pos["leverage"]
    margin = pos["margin"]

    if pos["side"] == "LONG":
        gross_pnl = (exit_price - entry) * qty
    else:
        gross_pnl = (entry - exit_price) * qty

    commission  = exit_price * qty * TAKER_FEE
    net_pnl     = gross_pnl - commission
    virtual_balance += margin + net_pnl
    virtual_balance  = max(0.0, virtual_balance)
    return net_pnl


def virt_close_partial(symbol: str, exit_price: float, close_qty: float) -> float:
    """Закрыть часть позиции (TP1 — 50%). Возвращает net PnL закрытой части."""
    global virtual_balance
    pos = open_positions.get(symbol)
    if not pos:
        return 0.0

    entry         = pos["entry"]
    ratio         = close_qty / pos["qty"]
    margin_release = pos["margin"] * ratio

    if pos["side"] == "LONG":
        gross_pnl = (exit_price - entry) * close_qty
    else:
        gross_pnl = (entry - exit_price) * close_qty

    commission  = exit_price * close_qty * TAKER_FEE
    net_pnl     = gross_pnl - commission

    virtual_balance += margin_release + net_pnl
    pos["margin"]   -= margin_release
    pos["qty"]       = round(pos["qty"] - close_qty, 8)
    pos["risk_usd"] *= (1 - ratio)
    return net_pnl


# ══════════════════════════════════════════════════════════════════════════════
# АВТО-РАСЧЁТ ПЛЕЧА И ОБЪЁМА
# ══════════════════════════════════════════════════════════════════════════════

def calc_position(balance: float, entry: float, symbol: str) -> dict:
    risk_usd  = balance * RISK_PCT
    stop_dist = entry * STOP_PCT
    if stop_dist <= 0 or balance <= 0:
        return {"qty": 0, "leverage": 1, "risk_usd": 0, "margin": 0}

    qty_ideal = risk_usd / stop_dist
    notional  = qty_ideal * entry
    lev       = max(1, min(int(math.ceil(notional / balance)), MAX_LEVERAGE))

    info = lot(symbol)
    step = info["step"]
    qty  = math.floor(qty_ideal / step) * step
    qty  = round(qty, 8)

    if qty < info["min"]:
        return {"qty": 0, "leverage": lev, "risk_usd": 0, "margin": 0}

    real_risk = qty * stop_dist
    margin    = qty * entry / lev

    return {
        "qty":      qty,
        "leverage": lev,
        "risk_usd": round(real_risk, 4),
        "notional": round(notional, 2),
        "margin":   round(margin, 4),
    }


# ══════════════════════════════════════════════════════════════════════════════
# СИМУЛЯЦИЯ РЕАЛЬНЫХ УСЛОВИЙ (slippage + latency)
# ══════════════════════════════════════════════════════════════════════════════

def simulate_real(price: float, side: str) -> float:
    """Задержка 80-200мс + slippage 0.05-0.15% против позиции."""
    time.sleep(random.uniform(0.08, 0.20))
    slip = random.uniform(0.0005, 0.0015)
    return price * (1 + slip) if side == "BUY" else price * (1 - slip)


# ══════════════════════════════════════════════════════════════════════════════
# ИНДИКАТОРЫ (чистый pandas, без pandas_ta / numba)
# ══════════════════════════════════════════════════════════════════════════════

def _ema(series: pd.Series, length: int) -> pd.Series:
    return series.ewm(span=length, adjust=False).mean()


def _rsi(series: pd.Series, length: int) -> pd.Series:
    delta = series.diff()
    gain  = delta.clip(lower=0).ewm(com=length - 1, adjust=False).mean()
    loss  = (-delta.clip(upper=0)).ewm(com=length - 1, adjust=False).mean()
    rs    = gain / loss.replace(0, float("nan"))
    return 100 - (100 / (1 + rs))


def _atr(high: pd.Series, low: pd.Series, close: pd.Series, length: int) -> pd.Series:
    prev_close = close.shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low  - prev_close).abs(),
    ], axis=1).max(axis=1)
    return tr.ewm(com=length - 1, adjust=False).mean()


def calc_indicators(df: pd.DataFrame) -> pd.DataFrame:
    if len(df) < 55:
        return df
    df = df.copy()
    df["ema9"]    = _ema(df["close"], 9)
    df["ema21"]   = _ema(df["close"], 21)
    df["ema50"]   = _ema(df["close"], 50)
    df["rsi7"]    = _rsi(df["close"], 7)
    df["atr14"]   = _atr(df["high"], df["low"], df["close"], 14)
    df["vol_sma"] = df["volume"].rolling(10).mean()
    return df


def check_signal(df: pd.DataFrame) -> str:
    """Все 5 условий APEX-X1 для LONG / SHORT. Возвращает 'LONG', 'SHORT' или 'NONE'."""
    if len(df) < 55:
        return "NONE"
    cols = ["ema9", "ema21", "ema50", "rsi7", "vol_sma"]
    if df[cols].iloc[-1].isna().any() or df[cols].iloc[-2].isna().any():
        return "NONE"

    c    = df["close"].values
    h    = df["high"].values
    lo   = df["low"].values
    v    = df["volume"].values
    e9   = df["ema9"].values
    e21  = df["ema21"].values
    e50  = df["ema50"].values
    r    = df["rsi7"].values
    vs   = df["vol_sma"].values

    if (e9[-1] > e21[-1] and e9[-2] <= e21[-2] and   # EMA кросс вверх
        r[-1] > 45       and r[-2] < 45          and   # RSI пробой 45
        v[-1] > vs[-1] * 1.5                     and   # Объём
        c[-1] > max(h[-6:-1])                    and   # BOS вверх
        c[-1] > e50[-1]):                               # Выше EMA50
        return "LONG"

    if (e9[-1] < e21[-1] and e9[-2] >= e21[-2] and   # EMA кросс вниз
        r[-1] < 55       and r[-2] > 55          and   # RSI пробой 55
        v[-1] > vs[-1] * 1.5                     and   # Объём
        c[-1] < min(lo[-6:-1])                   and   # BOS вниз
        c[-1] < e50[-1]):                               # Ниже EMA50
        return "SHORT"

    return "NONE"


# ══════════════════════════════════════════════════════════════════════════════
# ДНЕВНОЙ ЛИМИТ
# ══════════════════════════════════════════════════════════════════════════════

def check_daily_loss() -> bool:
    global trading_active
    eq = virt_get_equity()
    if day_start_balance and day_start_balance > 0:
        dd = (day_start_balance - eq) / day_start_balance
        if dd >= MAX_DAILY_LOSS:
            trading_active = False
            _notify_bg(
                f"⛔ *Лимит потерь -{MAX_DAILY_LOSS*100:.0f}% достигнут.*\n"
                f"Эквити: `${eq:.2f}` (старт: `${day_start_balance:.2f}`)\n"
                "Торговля остановлена до UTC 00:00."
            )
            return False
    return True


# ══════════════════════════════════════════════════════════════════════════════
# ВХОД В СДЕЛКУ (виртуальный)
# ══════════════════════════════════════════════════════════════════════════════

def enter_trade(symbol: str, signal: str):
    price = get_price(symbol)
    if price <= 0:
        return

    side  = "BUY" if signal == "LONG" else "SELL"
    entry = simulate_real(price, side)
    bal   = virt_get_balance()
    calc  = calc_position(bal, entry, symbol)

    if calc["qty"] <= 0:
        log.warning(f"qty=0 {symbol} bal=${bal:.2f} price=${entry:.5g}")
        return

    lev = calc["leverage"]
    qty = calc["qty"]

    if signal == "LONG":
        sl, tp1, tp2 = entry*(1-STOP_PCT), entry*(1+TP1_PCT), entry*(1+TP2_PCT)
    else:
        sl, tp1, tp2 = entry*(1+STOP_PCT), entry*(1-TP1_PCT), entry*(1-TP2_PCT)

    if not virt_open(symbol, qty, entry, lev):
        return

    info     = lot(symbol)
    step     = info["step"]
    qty_half = math.floor(qty * TP1_CLOSE_RATIO / step) * step
    qty_rest = round(qty - qty_half, 8)
    qty_half = round(qty_half, 8)
    ps       = "LONG" if signal == "LONG" else "SHORT"
    margin   = calc["margin"]

    commission = entry * qty * TAKER_FEE
    slippage   = abs(entry - price)

    # Резервируем маржу
    global virtual_balance
    virtual_balance -= margin

    open_positions[symbol] = {
        "side": signal, "entry": entry, "sl": sl, "tp1": tp1, "tp2": tp2,
        "qty": qty, "qty_half": qty_half, "qty_rest": qty_rest,
        "tp1_hit": False, "tp1_pnl": 0.0,
        "leverage": lev, "risk_usd": calc["risk_usd"],
        "margin": margin, "pside": ps,
        "open_time": datetime.utcnow(),
    }

    _log_trade(symbol, side, qty, entry, sl, tp1, tp2, commission, slippage, "OPEN")

    em = "🟢" if signal == "LONG" else "🔴"
    _notify_bg(
        f"{em} *{signal} — {symbol}*  _(виртуальная сделка)_\n"
        f"Вход:   `${entry:.5g}`\n"
        f"SL:     `${sl:.5g}`  (-{STOP_PCT*100:.0f}%)\n"
        f"TP1:    `${tp1:.5g}`  (+{TP1_PCT*100:.0f}%)\n"
        f"TP2:    `${tp2:.5g}`  (+{TP2_PCT*100:.0f}%)\n"
        f"Объём:  `{qty}` шт.\n"
        f"Плечо:  `{lev}x`  (авто)\n"
        f"Риск:   `${calc['risk_usd']:.2f}`  ({RISK_PCT*100:.0f}% баланса)\n"
        f"Маржа:  `${margin:.2f}`  |  Комиссия: `${commission:.3f}`"
    )
    log.info(f"ENTER {signal} {symbol} @ {entry:.5g} qty={qty} lev={lev}x")


# ══════════════════════════════════════════════════════════════════════════════
# УПРАВЛЕНИЕ ПОЗИЦИЕЙ (виртуальное)
# ══════════════════════════════════════════════════════════════════════════════

def manage_position(symbol: str):
    pos = open_positions.get(symbol)
    if not pos:
        return
    price = get_price(symbol)
    if price <= 0:
        return

    side, entry = pos["side"], pos["entry"]

    # TP1 → частичное закрытие + стоп в безубыток
    if not pos["tp1_hit"]:
        if (side == "LONG" and price >= pos["tp1"]) or \
           (side == "SHORT" and price <= pos["tp1"]):
            pos["tp1_hit"] = True
            partial_pnl    = virt_close_partial(symbol, price, pos["qty_half"])
            pos["tp1_pnl"] = partial_pnl

            buf    = entry * 0.001
            new_sl = (entry + buf) if side == "LONG" else (entry - buf)
            pos["sl"] = new_sl

            _notify_bg(
                f"✅ *TP1 достигнут — {symbol}*  _(виртуальная)_\n"
                f"Цена: `${price:.5g}` | Частичный PnL: `${partial_pnl:+.2f}`\n"
                f"Стоп → безубыток `${new_sl:.5g}`\n"
                f"Остаток `{pos['qty']:.6g}` шт. идёт к TP2."
            )
            log.info(f"TP1 {symbol} partial_pnl={partial_pnl:+.2f} SL→{new_sl:.5g}")

    # Трейлинг
    if pos["tp1_hit"]:
        move = (price - entry) / entry if side == "LONG" else (entry - price) / entry
        if move >= TRAILING_PCT:
            trail = price * (1 - TRAILING_PCT) if side == "LONG" \
                    else price * (1 + TRAILING_PCT)
            if (side == "LONG" and trail > pos["sl"]) or \
               (side == "SHORT" and trail < pos["sl"]):
                pos["sl"] = trail
                log.info(f"Trail SL {symbol}: {trail:.5g}")

    # Закрытие по SL или TP2
    sl_hit  = (side == "LONG"  and price <= pos["sl"])  or \
              (side == "SHORT" and price >= pos["sl"])
    tp2_hit = (side == "LONG"  and price >= pos["tp2"]) or \
              (side == "SHORT" and price <= pos["tp2"])

    if sl_hit or tp2_hit:
        reason    = "TP2" if tp2_hit else "SL"
        net_pnl   = virt_close(symbol, price)
        total_pnl = net_pnl + pos.get("tp1_pnl", 0.0)
        comm      = price * pos["qty"] * TAKER_FEE

        _log_trade(symbol, side, pos["qty"], entry, pos["sl"],
                   pos["tp1"], pos["tp2"], comm, 0, reason, pnl=total_pnl)

        em = "🏆" if tp2_hit else "❌"
        _notify_bg(
            f"{em} *{reason} — {symbol}*  _(виртуальная)_\n"
            f"Вход: `${entry:.5g}` → Выход: `${price:.5g}`\n"
            f"PnL (нетто): `${total_pnl:+.2f}`  |  плечо было `{pos['leverage']}x`\n"
            f"Эквити: `${virt_get_equity():.2f}`"
        )
        del open_positions[symbol]
        log.info(f"CLOSE {reason} {symbol} @ {price:.5g} pnl={total_pnl:+.2f}")


# ══════════════════════════════════════════════════════════════════════════════
# ЛОГИРОВАНИЕ
# ══════════════════════════════════════════════════════════════════════════════

def _log_trade(symbol, side, qty, entry, sl, tp1, tp2,
               commission, slippage, status, pnl=None):
    row = {
        "time":       datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "symbol":     symbol,
        "side":       side,
        "qty":        qty,
        "entry":      round(entry, 6),
        "sl":         round(sl, 6),
        "tp1":        round(tp1, 6),
        "tp2":        round(tp2, 6),
        "commission": round(commission, 4),
        "slippage":   round(slippage, 6),
        "status":     status,
        "pnl":        round(pnl, 2) if pnl is not None else "",
        "equity":     round(virt_get_equity(), 2),
    }
    exists = os.path.exists("trade_log.csv")
    with open("trade_log.csv", "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=row.keys())
        if not exists:
            w.writeheader()
        w.writerow(row)
    trade_history.insert(0, row)
    if len(trade_history) > 50:
        trade_history.pop()


# ══════════════════════════════════════════════════════════════════════════════
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ВРЕМЕНИ
# ══════════════════════════════════════════════════════════════════════════════

def next_15m(now: datetime) -> datetime:
    nm = ((now.minute // 15) + 1) * 15
    if nm >= 60:
        nm = 0
        now += timedelta(hours=1)
    return now.replace(minute=nm, second=0, microsecond=0)


def sleep_until(t: datetime):
    d = (t - datetime.utcnow()).total_seconds()
    if d > 0:
        time.sleep(d)


def log_console():
    eq  = virt_get_equity()
    bal = virt_get_balance()
    pnl = (eq - day_start_balance) if day_start_balance else 0
    pct = pnl / day_start_balance * 100 if day_start_balance else 0
    ts  = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    st  = "▶ ACTIVE" if trading_active else "⏹ PAUSED"
    print(f"\n[{ts}] ── APEX-X1 PAPER {st} ──")
    for sym in SYMBOLS:
        if sym in open_positions:
            p    = open_positions[sym]
            pr   = get_price(sym)
            cpnl = (pr - p["entry"]) * p["qty"] if p["side"] == "LONG" \
                   else (p["entry"] - pr) * p["qty"]
            print(f"  {sym:<12} | {p['side']} @ ${p['entry']:.5g} lev={p['leverage']}x PnL ${cpnl:+.2f}")
        else:
            print(f"  {sym:<12} | —")
    print(f"  Эквити ${eq:.2f} | Своб. ${bal:.2f} | Позиций {len(open_positions)}/{MAX_POSITIONS} | PnL ${pnl:+.2f} ({pct:+.1f}%)")


# ══════════════════════════════════════════════════════════════════════════════
# ГЛАВНЫЙ ЦИКЛ
# ══════════════════════════════════════════════════════════════════════════════

def trading_loop():
    global day_start_balance, trading_active
    fetch_contract_info()
    day_start_balance = virt_get_equity()
    log.info(f"Paper loop started. Virtual balance=${virtual_balance:.2f}")

    while not stop_event.is_set():
        if not trading_active:
            now = datetime.utcnow()
            if now.hour == 0 and now.minute < 2:
                day_start_balance = virt_get_equity()
                trading_active    = True
                log.info("UTC midnight — trading resumed")
            time.sleep(30)
            continue

        try:
            sleep_until(next_15m(datetime.utcnow()) + timedelta(seconds=5))
            if stop_event.is_set():
                break
            if not check_daily_loss():
                continue

            for sym in SYMBOLS:
                if stop_event.is_set():
                    break
                is_res    = sym not in PRIMARY_SYMBOLS
                prim_free = any(s not in open_positions for s in PRIMARY_SYMBOLS)
                slots     = MAX_POSITIONS - len(open_positions)
                if is_res and slots <= 1 and prim_free:
                    continue
                if slots <= 0 and sym not in open_positions:
                    continue

                df = get_klines(sym, TIMEFRAME, KLINES_LIMIT)
                if df.empty or len(df) < 55:
                    continue
                df = calc_indicators(df)

                if sym in open_positions:
                    manage_position(sym)
                elif len(open_positions) < MAX_POSITIONS:
                    sig = check_signal(df)
                    if sig != "NONE":
                        enter_trade(sym, sig)

            log_console()
        except Exception as e:
            log.error(f"Loop error: {e}", exc_info=True)
            time.sleep(10)

    # При остановке — закрыть все виртуальные позиции по текущей цене
    for sym in list(open_positions.keys()):
        pr = get_price(sym)
        if pr > 0:
            virt_close(sym, pr)
    log.info("All virtual positions closed.")


# ══════════════════════════════════════════════════════════════════════════════
# TELEGRAM
# ══════════════════════════════════════════════════════════════════════════════

def _notify_bg(text: str):
    if bot_app and TG_CHAT_ID:
        asyncio.run_coroutine_threadsafe(_tg_send(text), bot_app.loop)


async def _tg_send(text: str):
    try:
        await bot_app.bot.send_message(TG_CHAT_ID, text, parse_mode=ParseMode.MARKDOWN)
    except Exception as e:
        log.error(f"TG: {e}")


async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    global trading_active
    trading_active = True
    eq  = virt_get_equity()
    bal = virt_get_balance()
    await update.message.reply_text(
        "🚀 *APEX-X1 Paper Trading запущен*\n\n"
        f"💰 Виртуальный эквити: `${eq:.2f}`\n"
        f"🆓 Свободная маржа:    `${bal:.2f}`\n\n"
        f"Риск/сделку: `{RISK_PCT*100:.0f}%`  →  `${eq*RISK_PCT:.2f}` при стопе\n"
        f"Стоп: `{STOP_PCT*100:.0f}%` от входа\n"
        f"Плечо: авто (макс `{MAX_LEVERAGE}x`)\n"
        f"TP1: `+{TP1_PCT*100:.0f}%`  |  TP2: `+{TP2_PCT*100:.0f}%`\n"
        f"Лимит потерь/день: `-{MAX_DAILY_LOSS*100:.0f}%`\n"
        f"Макс. позиций: `{MAX_POSITIONS}`\n\n"
        "📡 Цены: реальный BingX Public API\n"
        "🎭 Сделки: виртуальные (API ключ не нужен)\n\n"
        "/help — все команды",
        parse_mode=ParseMode.MARKDOWN,
    )


async def cmd_stop(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    global trading_active
    trading_active = False
    await update.message.reply_text(
        "⏹ *Торговля на паузе.*\nВиртуальные позиции сохранены.\n/start — возобновить",
        parse_mode=ParseMode.MARKDOWN,
    )


async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    eq  = virt_get_equity()
    bal = virt_get_balance()
    pnl = (eq - day_start_balance) if day_start_balance else 0
    pct = pnl / day_start_balance * 100 if day_start_balance else 0
    st  = "🟢 Активен" if trading_active else "🔴 Пауза"
    lines = [
        f"*APEX-X1 Paper — {st}*",
        f"Эквити:      `${eq:.2f}`",
        f"Своб. маржа: `${bal:.2f}`",
        f"Дневной PnL: `${pnl:+.2f}` ({pct:+.1f}%)",
        f"Позиций: `{len(open_positions)}/{MAX_POSITIONS}`",
        "",
    ]
    if open_positions:
        lines.append("*Открытые виртуальные позиции:*")
        for sym, pos in open_positions.items():
            pr   = get_price(sym)
            cpnl = (pr - pos["entry"]) * pos["qty"] if pos["side"] == "LONG" \
                   else (pos["entry"] - pr) * pos["qty"]
            em = "🟢" if pos["side"] == "LONG" else "🔴"
            lines.append(
                f"{em} `{sym}` {pos['side']}  lev `{pos['leverage']}x`\n"
                f"   Вход `${pos['entry']:.5g}` → тек `${pr:.5g}`\n"
                f"   PnL `${cpnl:+.2f}`  SL `${pos['sl']:.5g}`"
            )
    else:
        lines.append("_Позиций нет_")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)


async def cmd_pnl(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    eq  = virt_get_equity()
    pnl = (eq - day_start_balance) if day_start_balance else 0
    pct = pnl / day_start_balance * 100 if day_start_balance else 0
    lim = MAX_DAILY_LOSS * (day_start_balance or eq)
    rem = lim - max(0, -pnl)
    em  = "📈" if pnl >= 0 else "📉"
    await update.message.reply_text(
        f"{em} *Дневной P&L (виртуальный)*\n\n"
        f"Старт дня:  `${day_start_balance:.2f}`\n"
        f"Эквити:     `${eq:.2f}`\n"
        f"Изменение:  `${pnl:+.2f}` ({pct:+.1f}%)\n\n"
        f"До лимита потерь: `${max(0,rem):.2f}` из `${lim:.2f}`",
        parse_mode=ParseMode.MARKDOWN,
    )


async def cmd_trades(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not trade_history:
        await update.message.reply_text("_Сделок пока нет._", parse_mode=ParseMode.MARKDOWN)
        return
    lines = ["*Последние виртуальные сделки:*\n"]
    for t in trade_history[:10]:
        ps  = f"  PnL `${float(t['pnl']):+.2f}`" if t.get("pnl") else ""
        se  = "🟢" if t["side"] == "BUY" else "🔴"
        ste = {"OPEN": "🔓", "TP2": "🏆", "SL": "❌", "TP1": "✅"}.get(t["status"], "•")
        lines.append(
            f"{ste}{se} `{t['symbol']}` *{t['status']}*{ps}\n"
            f"   `{t['time']}` qty=`{t['qty']}` @ `${t['entry']}`"
        )
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)


async def cmd_reset(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Сбросить виртуальный счёт к начальному балансу."""
    global virtual_balance, day_start_balance, trading_active
    if open_positions:
        await update.message.reply_text(
            "⚠️ Есть открытые позиции. Нажми /stop и дождись их закрытия.",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    trading_active    = False
    virtual_balance   = VIRTUAL_BALANCE
    day_start_balance = VIRTUAL_BALANCE
    trade_history.clear()
    await update.message.reply_text(
        f"🔄 *Виртуальный счёт сброшен*\n\nНовый баланс: `${VIRTUAL_BALANCE:.2f}` USDT\n/start — начать заново",
        parse_mode=ParseMode.MARKDOWN,
    )


async def cmd_risk(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    eq  = virt_get_equity()
    bal = virt_get_balance()
    lines = [
        f"*Авто-расчёт позиций  (эквити `${eq:.2f}`, своб. `${bal:.2f}`)*\n",
        f"Риск/сделку: `{RISK_PCT*100:.0f}%` = `${eq*RISK_PCT:.2f}`\n",
    ]
    for sym in ["BTC-USDT", "ETH-USDT", "SOL-USDT"]:
        price = get_price(sym)
        if price <= 0:
            continue
        c = calc_position(bal, price, sym)
        lines.append(
            f"`{sym}`  цена `${price:.5g}`\n"
            f"   Объём: `{c['qty']}` шт.\n"
            f"   Плечо: `{c['leverage']}x`  (авто)\n"
            f"   Маржа: `${c['margin']:.2f}`\n"
            f"   Риск при стопе: `${c['risk_usd']:.2f}`\n"
        )
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)


async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "*APEX-X1 Paper Trading — команды:*\n\n"
        "/start   — запустить торговлю\n"
        "/stop    — пауза\n"
        "/status  — виртуальные позиции и баланс\n"
        "/pnl     — дневной P&L\n"
        "/trades  — последние 10 сделок\n"
        "/risk    — расчёт плеча/объёма\n"
        "/reset   — сбросить счёт до начального баланса\n"
        "/help    — эта справка\n\n"
        "📡 Цены: реальный BingX Public API\n"
        "🎭 Торговля: виртуальная (API ключ не нужен)",
        parse_mode=ParseMode.MARKDOWN,
    )


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main():
    global bot_app
    if not TG_BOT_TOKEN:
        log.error("TG_BOT_TOKEN не задан в .env")
        return

    log.info(f"APEX-X1 Paper Trading. Виртуальный баланс: ${VIRTUAL_BALANCE:.2f} USDT")
    Thread(target=trading_loop, daemon=True).start()

    bot_app = Application.builder().token(TG_BOT_TOKEN).build()
    for cmd, fn in [
        ("start",  cmd_start),
        ("stop",   cmd_stop),
        ("status", cmd_status),
        ("pnl",    cmd_pnl),
        ("trades", cmd_trades),
        ("reset",  cmd_reset),
        ("risk",   cmd_risk),
        ("help",   cmd_help),
    ]:
        bot_app.add_handler(CommandHandler(cmd, fn))

    log.info("Telegram bot polling. Отправь /start чтобы начать.")
    bot_app.run_polling(allowed_updates=Update.ALL_TYPES)
    stop_event.set()


if __name__ == "__main__":
    main()
