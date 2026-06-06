import asyncio
import requests
import os
import time
from collections import deque
from threading import Thread
from flask import Flask

FAPI = "https://fapi.binance.com"

import re as _re

def http_get(path, params=None):
    r = requests.get(f"{FAPI}{path}", params=params, timeout=8)
    data = r.json()
    # كشف حظر IP من Binance — يرفع استثناءً فوراً دون نوم (النوم في الـ caller)
    if isinstance(data, dict) and data.get('code') in (-1003, -1015):
        msg = data.get('msg', '')
        m = _re.search(r'until (\d{10,13})', msg)
        if m:
            ts_ms  = int(m.group(1))
            ts_sec = ts_ms / 1000 if ts_ms > 1e10 else ts_ms
            wait   = max(5, ts_sec - time.time() + 2)
        else:
            wait = 65
        raise ConnectionError(f"rate-limited:{wait:.0f}:{msg[:60]}")
    return data


def load_crypto_symbols():
    """يجلب من Binance رموز الكريبتو الحقيقية فقط (underlyingType == COIN)"""
    try:
        data = http_get("/fapi/v1/exchangeInfo")
        allowed = set()
        for s in data.get('symbols', []):
            if s.get('underlyingType', '') == 'COIN':
                allowed.add(s['symbol'])
        total = len(data.get('symbols', []))
        excluded = total - len(allowed)
        print(f"✅ كريبتو حقيقي: {len(allowed)} عملة | 🚫 محذوف: {excluded} (أسهم/سلع/مؤشرات/ليلي)")
        return allowed
    except Exception as e:
        print(f"⚠️ فشل تحميل قائمة العملات: {e}")
        return set()

# ─── خادم الويب ───
app = Flask('')

@app.route('/')
def home():
    return "⚡ Volume-First Early Detection Bot — Active!"

def run_flask():
    app.run(host='0.0.0.0', port=5000)

def keep_alive():
    t = Thread(target=run_flask)
    t.daemon = True
    t.start()

# ─── الإعدادات ───
TELEGRAM_TOKEN     = os.environ.get('TELEGRAM_TOKEN', '')
TELEGRAM_CHAT_ID   = os.environ.get('TELEGRAM_CHAT_ID', '')

MIN_VOLUME_USD       = float(os.environ.get('MIN_VOLUME_USD', '3000000'))  # 3M$ — تغطية أوسع مع فلترة العملات الصغيرة
DISABLE_BTC_FILTER   = os.environ.get('DISABLE_BTC_FILTER', 'true').lower() == 'true'
BTC_SAFETY_THRESHOLD = float(os.environ.get('BTC_SAFETY_THRESHOLD', '-2.5'))

# ─── الذاكرة ───
price_history    = {}
volume_history   = {}
last_24h_volume  = {}
last_alert_time  = {}
btc_is_safe      = True
bot_paused       = False
bot_start_time   = time.time()
total_signals    = 0
last_tickers_count = 0

POLL_INTERVAL       = 3    # كل 3 ثواني — يمنع حظر Binance (ticker=40وزن × 20/دقيقة = 800 فقط)
ALERT_COOLDOWN      = 1800  # 30 دقيقة — الحد الأقصى لإعادة الفحص
RECHECK_COOLDOWN    = 600   # 10 دقائق — إعادة فحص الزخم على عملة سبق إشعارها
MAX_HISTORY_SECONDS = 3600

# ─── قائمة بيضاء: كريبتو حقيقي فقط (COIN) ───
CRYPTO_SYMBOLS = load_crypto_symbols()

# ════════════════════════════════════════
#  الطبقة 1
# ════════════════════════════════════════
VOL_SPIKE_MULTIPLIER = 10.0  # انفجار حجم حقيقي — يمنع الكشف أثناء الدامب
VOL_AVG_WINDOW_SEC   = 300

PRICE_MOVE_WINDOW_SEC = 15   # 15 ثانية بدل 30 = كشف أسرع
PRICE_MOVE_MIN_PCT    = 0.4

MARKET_NOISE_THRESHOLD = 25  # إذا 25+ عملة تنفجر معاً → دامب سوق، تجاهل الكل
MAX_FLAGGED_PER_CYCLE  = 4   # أقوى 4 فقط لكل دورة

# ── مُشغّل "موجة الاستمرار" ──────────────────────────────────────
WAVE_DAILY_PCT         = 30.0  # تغيير 24ساعة ≥ 30% = العملة في موجة قوية
WAVE_VOL_MULTIPLIER    = 5.0   # انفجار حجم أخف كافٍ لأنها تسير بالفعل
WAVE_CONFIRM_TFI       = 0.40  # الحد الأدنى لـ TFI عند موجة الاستمرار (أخف من الإشارة العادية)
# ── تجاوز الشرط عند انفجار هائل جداً ───────────────────────────
MEGA_SPIKE_OVERRIDE    = 25.0  # إذا انفجر الحجم ≥ 25x → يُقبَل TFI ≥ 40% بدل 60%

# ════════════════════════════════════════
#  الطبقة 2
# ════════════════════════════════════════
OB_LEVELS         = 10
OB_MIN_IMBALANCE  = 1.2
TRADE_COUNT       = 100  # عينة كبيرة للدقة + حساب السرعة
TRADE_MIN_BUY_PCT = 0.60
TRADE_RECENT_PCT  = 0.60  # خفضنا ليتناسب مع TFI حجمي

OB_SEMAPHORE    = asyncio.Semaphore(4)  # دفتر الأوامر فقط
FLOW_SEMAPHORE  = asyncio.Semaphore(4)  # تدفق الصفقات منفصل

ob_history = {}  # symbol → (bids_usdt, asks_usdt, timestamp) — لحساب Wall Erosion


# ─────────────────────────────────────────────
def fetch_all_tickers():
    data = http_get("/fapi/v1/ticker/24hr")
    if not isinstance(data, list):
        return {}
    result = {}
    for t in data:
        sym = t.get('symbol', '')
        if not sym.endswith('USDT'):
            continue
        if 'BUSD' in sym or 'USDC' in sym:
            continue
        try:
            result[sym] = {
                'price':      float(t['lastPrice']),
                'volume':     float(t['quoteVolume']),
                'change_pct': float(t['priceChangePercent'])
            }
        except:
            pass
    return result


def send_telegram(msg, chat_id=None):
    if not TELEGRAM_TOKEN:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={
                "chat_id": chat_id or TELEGRAM_CHAT_ID,
                "text": msg,
                "parse_mode": "Markdown"
            },
            timeout=10
        )
    except Exception as e:
        print(f"❌ تيليغرام: {e}")


def get_telegram_updates(offset):
    if not TELEGRAM_TOKEN:
        return []
    try:
        r = requests.get(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates",
            params={"offset": offset, "timeout": 10, "allowed_updates": ["message"]},
            timeout=15
        )
        data = r.json()
        if data.get("ok"):
            return data.get("result", [])
    except:
        pass
    return []


def get_price_ago(history, seconds, now):
    target = now - seconds
    ref = None
    for price, ts in history:
        if ts <= target:
            ref = price
        else:
            break
    return ref


def calc_vol_avg(vol_hist, window_sec, now):
    cutoff = now - window_sec
    vals = [v for v, ts in vol_hist if ts >= cutoff]
    return (sum(vals) / len(vals)) if vals else 0.0


def calc_ema(prices, period):
    """EMA من قائمة أسعار (الأقدم أولاً)"""
    if len(prices) < period:
        return None
    k = 2 / (period + 1)
    ema = sum(prices[:period]) / period
    for p in prices[period:]:
        ema = p * k + ema * (1 - k)
    return ema


def get_ema_signal(hist, now):
    """
    EMA سريع (20 ث) مقابل بطيء (60 ث) على أسعار اللحظة.
    يُرجع: (ema_fast, ema_slow, signal_str)
    """
    cutoff = now - 120
    prices = [p for p, ts in hist if ts >= cutoff]
    if len(prices) < 60:
        return None, None, "جارٍ الجمع…"
    ema_fast = calc_ema(prices, 20)
    ema_slow = calc_ema(prices, 60)
    if ema_fast is None or ema_slow is None:
        return None, None, "جارٍ الجمع…"
    if ema_fast > ema_slow * 1.0003:
        signal = "📈 EMA صاعد ✅"
    elif ema_fast < ema_slow * 0.9997:
        signal = "📉 EMA هابط ⚠️"
    else:
        signal = "➡️ EMA محايد"
    return ema_fast, ema_slow, signal


def get_price_accel(hist, now):
    """
    تسارع السعر: مقارنة تغير السعر في آخر 5 ثواني مقابل 5-10 ثواني قبلها.
    موجب = تسارع صعودي ✅  |  سالب = تباطؤ ⚠️
    """
    p_now  = get_price_ago(hist, 0, now)   # approx current
    p_5s   = get_price_ago(hist, 5, now)
    p_10s  = get_price_ago(hist, 10, now)
    if not p_now or not p_5s or not p_10s or p_10s == 0 or p_5s == 0:
        return None, "جارٍ الجمع…"
    chg_recent = (p_now  - p_5s)  / p_5s  * 100
    chg_prev   = (p_5s   - p_10s) / p_10s * 100
    accel = chg_recent - chg_prev
    if accel > 0.01:
        return accel, f"🚀 تسارع +{accel:.3f}% ✅"
    elif accel < -0.01:
        return accel, f"🐢 تباطؤ {accel:.3f}% ⚠️"
    else:
        return accel, "➡️ مستقر"


def format_uptime():
    elapsed = int(time.time() - bot_start_time)
    h = elapsed // 3600
    m = (elapsed % 3600) // 60
    s = elapsed % 60
    return f"{h}س {m}د {s}ث"


# ─────────────────────────────────────────────
#  معالج أوامر تيليغرام
# ─────────────────────────────────────────────
async def telegram_commands_loop():
    global bot_paused, total_signals, last_tickers_count

    offset = 0
    print("🤖 مستمع أوامر تيليغرام — جاهز")

    while True:
        try:
            updates = await asyncio.to_thread(get_telegram_updates, offset)

            for update in updates:
                offset = update["update_id"] + 1
                msg = update.get("message", {})
                text = msg.get("text", "").strip()
                chat_id = str(msg.get("chat", {}).get("id", ""))

                if not text.startswith("/"):
                    continue

                cmd = text.split()[0].lower().replace(f"@", " ").split()[0]
                print(f"📩 أمر: {cmd} من {chat_id}")

                if cmd == "/status":
                    state = "⏸ *موقوف مؤقتاً*" if bot_paused else "✅ *يعمل*"
                    btc_state = "✅ آمن" if btc_is_safe else "⚠️ هابط"
                    reply = (
                        f"📊 *حالة البوت*\n\n"
                        f"الحالة: {state}\n"
                        f"⏱ وقت التشغيل: `{format_uptime()}`\n"
                        f"🪙 عملات مُراقَبة: `{last_tickers_count}`\n"
                        f"📡 إشارات إجمالية: `{total_signals}`\n"
                        f"🟡 BTC: {btc_state}\n"
                        f"🔕 فلتر BTC: {'مُعطَّل' if DISABLE_BTC_FILTER else 'مُفعَّل'}"
                    )
                    await asyncio.to_thread(send_telegram, reply, chat_id)

                elif cmd == "/pause":
                    if bot_paused:
                        await asyncio.to_thread(send_telegram, "⏸ البوت موقوف بالفعل.", chat_id)
                    else:
                        bot_paused = True
                        await asyncio.to_thread(send_telegram, "⏸ *تم إيقاف البوت مؤقتاً.*\nأرسل /resume للاستئناف.", chat_id)
                        print("⏸ البوت موقوف بأمر تيليغرام")

                elif cmd == "/resume":
                    if not bot_paused:
                        await asyncio.to_thread(send_telegram, "✅ البوت يعمل بالفعل.", chat_id)
                    else:
                        bot_paused = False
                        await asyncio.to_thread(send_telegram, "✅ *تم استئناف البوت.*\nيراقب السوق الآن.", chat_id)
                        print("✅ البوت استُؤنف بأمر تيليغرام")

                elif cmd == "/stats":
                    now = time.time()
                    signals_1h = sum(1 for t in last_alert_time.values() if now - t < 3600)
                    signals_24h = sum(1 for t in last_alert_time.values() if now - t < 86400)
                    reply = (
                        f"📈 *إحصائيات البوت*\n\n"
                        f"⚡ إشارات آخر ساعة: `{signals_1h}`\n"
                        f"📊 إشارات آخر 24 ساعة: `{signals_24h}`\n"
                        f"🏆 إجمالي الإشارات: `{total_signals}`\n"
                        f"🪙 عملات مُراقَبة: `{last_tickers_count}`\n"
                        f"⏱ وقت التشغيل: `{format_uptime()}`"
                    )
                    await asyncio.to_thread(send_telegram, reply, chat_id)

                elif cmd == "/help":
                    reply = (
                        "🤖 *أوامر البوت*\n\n"
                        "/status — حالة البوت الحالية\n"
                        "/pause — إيقاف مؤقت للمسح\n"
                        "/resume — استئناف المسح\n"
                        "/stats — إحصائيات الإشارات\n"
                        "/help — قائمة الأوامر"
                    )
                    await asyncio.to_thread(send_telegram, reply, chat_id)

                else:
                    await asyncio.to_thread(send_telegram, "❓ أمر غير معروف. أرسل /help لقائمة الأوامر.", chat_id)

        except Exception as e:
            print(f"⚠️ خطأ في مستمع الأوامر: {e}")

        await asyncio.sleep(2)


# ─────────────────────────────────────────────
#  الطبقة 2
# ─────────────────────────────────────────────
async def check_order_book(symbol):
    """
    يجلب دفتر الأوامر ويحسب:
    - ob_ratio   : نسبة bids/asks بالقيمة (أوامر معلّقة)
    - bids_usdt  : قيمة أوامر الشراء المعلّقة
    - asks_usdt  : قيمة أوامر البيع المعلّقة
    - wall_erosion: معدل تآكل جدار الشراء مقارنةً بالقياس السابق (+= يتآكل)
    """
    async with OB_SEMAPHORE:
        try:
            ob = await asyncio.to_thread(http_get, "/fapi/v1/depth",
                                         {"symbol": symbol, "limit": OB_LEVELS})
            if not isinstance(ob, dict) or 'bids' not in ob:
                return 0.0, 0.0, 0.0, 0.0
            bids = sum(float(b[0]) * float(b[1]) for b in ob['bids'])
            asks = sum(float(a[0]) * float(a[1]) for a in ob['asks'])
            ob_ratio = (bids / asks) if asks > 0 else 99.0

            now = time.time()
            prev = ob_history.get(symbol)
            if prev:
                prev_bids, prev_asks, prev_ts = prev
                elapsed = max(now - prev_ts, 0.001)
                # معدل التغيّر الموحَّد لكل ثانية
                wall_erosion = ((prev_bids - bids) / prev_bids / elapsed) if prev_bids > 0 else 0.0
            else:
                wall_erosion = 0.0

            ob_history[symbol] = (bids, asks, now)
            return ob_ratio, bids, asks, wall_erosion
        except:
            return 0.0, 0.0, 0.0, 0.0


async def check_trade_flow(symbol):
    """
    يحسب تدفق الصفقات الفعلية المُنفَّذة بالحجم الحقيقي (USDT) لا بالعدد.
    يستخدم /fapi/v1/trades (quoteQty = USDT مباشرة، موثوق ولا حد معدل صارم).
    isBuyerMaker=False → المشتري بادر بالسعر السوقي (شراء حقيقي)
    isBuyerMaker=True  → البائع بادر بالسعر السوقي  (بيع حقيقي)
    يُرجع: total_ratio, recent_ratio, buy_vol, sell_vol, tfi, velocity
    """
    async with FLOW_SEMAPHORE:
        try:
            trades = await asyncio.to_thread(
                http_get, "/fapi/v1/trades",
                {"symbol": symbol, "limit": TRADE_COUNT}
            )
            if not isinstance(trades, list) or len(trades) < 10:
                print(f"⚠️ flow-err {symbol}: resp={type(trades)} len={len(trades) if isinstance(trades,list) else '?'}")
                return 0.0, 0.0, 0.0, 0.0, 0.0, 0.0

            # ── حجم الشراء/البيع الفعلي (quoteQty = USDT محسوب مسبقاً) ──
            buy_vol  = sum(float(t['quoteQty']) for t in trades if not t['isBuyerMaker'])
            sell_vol = sum(float(t['quoteQty']) for t in trades if     t['isBuyerMaker'])
            total_vol = buy_vol + sell_vol
            tfi = buy_vol / total_vol if total_vol > 0 else 0.0

            # ── نسبة العدد (للاتساق مع الشرط المبسَّط) ──
            buys_count  = sum(1 for t in trades if not t['isBuyerMaker'])
            total_ratio = buys_count / len(trades)

            # ── آخر ربع الصفقات = التسارع الأحدث (حجم حقيقي) ──
            recent = trades[len(trades) * 3 // 4:]
            buy_vol_r  = sum(float(t['quoteQty']) for t in recent if not t['isBuyerMaker'])
            sell_vol_r = sum(float(t['quoteQty']) for t in recent if     t['isBuyerMaker'])
            tot_vol_r  = buy_vol_r + sell_vol_r
            recent_ratio = buy_vol_r / tot_vol_r if tot_vol_r > 0 else 0.0

            # ── سرعة التنفيذ: صفقات/ثانية خلال آخر 10 ثواني ──
            if trades and 'time' in trades[0]:
                last_ts  = trades[-1]['time']
                cutoff   = last_ts - 10_000
                recent10 = [t for t in trades if t['time'] >= cutoff]
                velocity = len(recent10) / 10.0
            else:
                velocity = 0.0

            return total_ratio, recent_ratio, buy_vol, sell_vol, tfi, velocity
        except Exception as e:
            print(f"⚠️ flow-exc {symbol}: {e}")
            return 0.0, 0.0, 0.0, 0.0, 0.0, 0.0


async def deep_analyze(symbol):
    ob_result, flow_result = await asyncio.gather(
        check_order_book(symbol),
        check_trade_flow(symbol)
    )
    ob_ratio, bids_usdt, asks_usdt, wall_erosion = ob_result
    total_ratio, recent_ratio, buy_vol, sell_vol, tfi, velocity = flow_result

    # كشف مصيدة الجدار السعري (Fake Wall):
    # دفتر مرتفع + البيع الفعلي يسيطر + الجدار يتآكل بسرعة
    ob_spoofing  = (ob_ratio >= 1.5 and tfi < 0.42)
    fake_wall    = (ob_ratio >= 1.8 and tfi < 0.45 and wall_erosion > 0.03)

    # كشف التراكم المخفي (Hidden Accumulation):
    # شراء فعلي يسيطر بحجم كبير لكن دفتر الأوامر يبدو عادياً
    hidden_accum = (tfi >= 0.68 and recent_ratio >= 0.65 and ob_ratio < 1.4)

    flow_ok = tfi >= TRADE_MIN_BUY_PCT and recent_ratio >= TRADE_RECENT_PCT

    # ── تجاوز الشرط عند انفجار هائل جداً (≥25x) + TFI معقول (≥40%) ──
    # هذا يُغطّي موجات ALLO/HIGH التي قد تكون TFI أخف لكن الانفجار حقيقي
    # (trig_val لا تُمرَّر هنا — نُمررها عبر caller لاحقاً)

    if ob_ratio == 0.0:
        confirmed = flow_ok
    else:
        confirmed = ob_ratio >= OB_MIN_IMBALANCE and flow_ok

    return (confirmed, ob_ratio, bids_usdt, asks_usdt, wall_erosion,
            total_ratio, recent_ratio, buy_vol, sell_vol, tfi, velocity,
            ob_spoofing, fake_wall, hidden_accum)


# ─────────────────────────────────────────────
#  الحلقة الرئيسية
# ─────────────────────────────────────────────
async def scalping_loop():
    global price_history, volume_history, last_24h_volume, btc_is_safe
    global total_signals, last_tickers_count

    cycle = 0
    print("⚡ بوت الكشف المبكر — الحجم أولاً")
    print(f"   المُشغّل 1: انفجار الحجم >{VOL_SPIKE_MULTIPLIER}x المتوسط ← يسبق السعر!")
    print(f"   المُشغّل 2: تحرك السعر >{PRICE_MOVE_MIN_PCT}% في {PRICE_MOVE_WINDOW_SEC}ث")
    print(f"   التأكيد:   دفتر أوامر >{OB_MIN_IMBALANCE}x + شراء >{TRADE_MIN_BUY_PCT*100:.0f}%")

    while True:
        try:
            if bot_paused:
                await asyncio.sleep(2)
                continue

            now = time.time()

            tickers = await asyncio.to_thread(fetch_all_tickers)
            if not tickers:
                await asyncio.sleep(POLL_INTERVAL)
                continue

            btc = tickers.get('BTCUSDT')
            if btc:
                btc_is_safe = btc['change_pct'] > BTC_SAFETY_THRESHOLD

            if not DISABLE_BTC_FILTER and not btc_is_safe:
                print("⏸ BTC هابط — انتظار...")
                await asyncio.sleep(15)
                continue

            flagged = []

            tracked = 0
            for symbol, info in tickers.items():
                if info['volume'] < MIN_VOLUME_USD:
                    continue

                if CRYPTO_SYMBOLS and symbol not in CRYPTO_SYMBOLS:
                    continue
                tracked += 1

                current_price  = info['price']
                current_volume = info['volume']

                if symbol not in price_history:
                    price_history[symbol] = deque()
                price_history[symbol].append((current_price, now))
                while price_history[symbol] and now - price_history[symbol][0][1] > MAX_HISTORY_SECONDS:
                    price_history[symbol].popleft()

                if symbol not in volume_history:
                    volume_history[symbol] = deque()
                if symbol in last_24h_volume:
                    vol_delta = max(0.0, current_volume - last_24h_volume[symbol])
                    volume_history[symbol].append((vol_delta, now))
                    while volume_history[symbol] and now - volume_history[symbol][0][1] > MAX_HISTORY_SECONDS:
                        volume_history[symbol].popleft()
                last_24h_volume[symbol] = current_volume

                last_alerted = last_alert_time.get(symbol)
                time_since_alert = (now - last_alerted) if last_alerted else None

                # تجاهل كامل إذا لم يمر 10 دقائق بعد
                if last_alerted and time_since_alert < RECHECK_COOLDOWN:
                    continue

                # هل هي عملة سبق إشعارها (بين 10 و30 دقيقة)؟
                is_recheck = bool(last_alerted and time_since_alert < ALERT_COOLDOWN)

                hist     = price_history[symbol]
                vol_hist = volume_history[symbol]

                triggered   = False
                trigger_lbl = ""
                trigger_val = 0.0

                change_pct = info.get('change_pct', 0.0)

                if len(vol_hist) >= 5:
                    current_vol_delta = vol_hist[-1][0]
                    avg_vol           = calc_vol_avg(vol_hist, VOL_AVG_WINDOW_SEC, now)

                    if avg_vol > 0 and current_vol_delta >= avg_vol * VOL_SPIKE_MULTIPLIER:
                        ref_30s = get_price_ago(hist, PRICE_MOVE_WINDOW_SEC, now)
                        price_move = ((current_price - ref_30s) / ref_30s * 100) if ref_30s else 0
                        if price_move >= 0:
                            triggered   = True
                            trigger_lbl = "💥 انفجار حجم"
                            trigger_val = current_vol_delta / avg_vol

                    # ── مُشغّل موجة الاستمرار ──────────────────────────────
                    # العملة تتحرك بقوة بالفعل (+30% يومياً) + حجم يُعاد تصاعده
                    if (not triggered and avg_vol > 0
                            and change_pct >= WAVE_DAILY_PCT
                            and current_vol_delta >= avg_vol * WAVE_VOL_MULTIPLIER):
                        triggered   = True
                        trigger_lbl = "🌊 موجة استمرار"
                        trigger_val = current_vol_delta / avg_vol

                if triggered:
                    avg_1h  = calc_vol_avg(vol_hist, 3600, now)
                    avg_30m = calc_vol_avg(vol_hist, 1800, now)
                    vs_24h  = (current_vol_delta / (info['volume'] / 86400)) if info['volume'] > 0 else 0
                    vs_1h   = (current_vol_delta / avg_1h)  if avg_1h  > 0 else 0
                    vs_30m  = (current_vol_delta / avg_30m) if avg_30m > 0 else 0
                    prev_5s     = [v for v, ts in list(vol_hist)[-6:-1]]
                    avg_5s      = sum(prev_5s) / len(prev_5s) if prev_5s else 0
                    vs_5s       = (current_vol_delta / avg_5s) if avg_5s > 0 else 0
                    sum_last5s  = sum(v for v, ts in list(vol_hist)[-5:])
                    sum_prev5s  = sum(v for v, ts in list(vol_hist)[-10:-5])
                    vol_5s_rising = (sum_prev5s > 0 and sum_last5s > sum_prev5s)
                    _, _, ema_sig  = get_ema_signal(hist, now)
                    _, accel_sig   = get_price_accel(hist, now)
                    flagged.append((symbol, current_price, trigger_lbl, trigger_val, info['volume'],
                                    is_recheck, vs_24h, vs_1h, vs_30m, vs_5s, vol_5s_rising,
                                    ema_sig, accel_sig, change_pct))

            last_tickers_count = tracked

            vol_flagged   = [f for f in flagged if "انفجار" in f[2] or "موجة" in f[2]]
            price_flagged = [f for f in flagged if "سعر"    in f[2]]

            if len(vol_flagged) > MARKET_NOISE_THRESHOLD:
                print(f"🌊 ضجيج سوق: {len(vol_flagged)} انفجار حجم متزامن — تجاهل")
                flagged = price_flagged
            else:
                flagged = sorted(flagged, key=lambda x: x[3], reverse=True)[:MAX_FLAGGED_PER_CYCLE]

            if flagged:
                print(f"🔍 طبقة 2: {len(flagged)} عملة مشبوهة...")

                results = await asyncio.gather(*[
                    deep_analyze(sym) for sym, _, _, _, _, _, _, _, _, _, _, _, _, _ in flagged
                ])

                for (symbol, price, trig_lbl, trig_val, daily_vol, is_recheck,
                     vs_24h, vs_1h, vs_30m, vs_5s, vol_5s_rising, ema_sig, accel_sig, change_pct), \
                    (confirmed, ob_ratio, bids_usdt, asks_usdt, wall_erosion,
                     total_ratio, recent_ratio, buy_vol, sell_vol, tfi, velocity,
                     ob_spoofing, fake_wall, hidden_accum) in zip(flagged, results):

                    # ── تجاوز الشرط عند انفجار هائل أو موجة استمرار ──────
                    is_wave   = "موجة" in trig_lbl
                    is_mega   = trig_val >= MEGA_SPIKE_OVERRIDE
                    mega_ok   = (is_mega or is_wave) and tfi >= WAVE_CONFIRM_TFI
                    if not confirmed and mega_ok:
                        confirmed = True

                    status = f"OB={ob_ratio:.1f}x TFI={tfi*100:.0f}% v={velocity:.1f}t/s WE={wall_erosion*100:.1f}%"
                    if not confirmed:
                        print(f"   ❌ {symbol} | {trig_lbl} {trig_val:.1f}x | {status}")
                        continue

                    link = f"https://www.binance.com/en/futures/{symbol}"
                    tp   = price * 1.008
                    sl   = price * 0.995

                    BOOM_THRESHOLD = 5.0
                    is_boom = vol_5s_rising and vs_5s >= BOOM_THRESHOLD and "انفجار" in trig_lbl

                    # ── نوع الإشعار ──────────────────────────────────────
                    if fake_wall:
                        header       = "🪤 *تحذير — مصيدة جدار سعري (Fake Wall)!*"
                        recheck_note = ""
                    elif hidden_accum:
                        header       = "🔍 *إشعار — تراكم مخفي (Hidden Accumulation)!*"
                        recheck_note = ""
                    elif is_boom:
                        header       = "🌟 *بوووووووم — انفجار لحظي مذهل!* 🌟"
                        recheck_note = ""
                    elif is_wave:
                        change_str   = f"+{change_pct:.0f}%" if change_pct > 0 else f"{change_pct:.0f}%"
                        header       = f"🌊 *موجة استمرار — {change_str} خلال 24 ساعة + حجم متصاعد!*"
                        recheck_note = ""
                    elif is_mega:
                        header       = f"🚀 *انفجار هائل {trig_val:.0f}x — دخول طارئ!*"
                        recheck_note = ""
                    elif is_recheck:
                        header       = "⭐ *إشارة مميزة — استمرار الزخم الشرائي!*"
                        recheck_note = "🔁 *تنبيه:* هذه العملة لا تزال تُظهر زخماً شرائياً بعد الإشارة الأولى!\n\n"
                    elif "انفجار" in trig_lbl:
                        header       = "💥 *انفجار حجم — دخول قبل السعر!*"
                        recheck_note = ""
                    else:
                        header       = "⚡ *إشارة دخول مبكر!*"
                        recheck_note = ""

                    # ── تصنيف قوة الإشارة ────────────────────────────────
                    sig_pts = 0
                    if ob_ratio >= 2.0:      sig_pts += 3
                    elif ob_ratio >= 1.5:    sig_pts += 2
                    elif ob_ratio >= 1.2:    sig_pts += 1
                    if tfi >= 0.80:          sig_pts += 3
                    elif tfi >= 0.70:        sig_pts += 2
                    elif tfi >= 0.60:        sig_pts += 1
                    if trig_val >= 30:       sig_pts += 3
                    elif trig_val >= 15:     sig_pts += 2
                    elif trig_val >= 10:     sig_pts += 1
                    if recent_ratio >= 0.75: sig_pts += 1

                    sig_grade = ("🔴 *قوي جداً*" if sig_pts >= 7
                                 else "🟡 *متوسط*" if sig_pts >= 4
                                 else "🟢 *ضعيف*")
                    sig_pts_clamped = min(sig_pts, 10)
                    sig_bar = "█" * sig_pts_clamped + "░" * (10 - sig_pts_clamped)

                    # ── مؤشر الحقيقة السعرية (تقييم البوت) ──────────────
                    vp = 0
                    if tfi >= 0.68:              vp += 3
                    elif tfi >= 0.60:            vp += 2
                    elif tfi >= 0.52:            vp += 1
                    if recent_ratio >= 0.72:     vp += 2
                    elif recent_ratio >= 0.58:   vp += 1
                    if velocity >= 5.0:          vp += 2
                    elif velocity >= 2.0:        vp += 1
                    if wall_erosion >= 0.05:     vp += 2   # الجدار يُؤكل = شراء حقيقي
                    elif wall_erosion > 0:       vp += 1
                    if ob_ratio >= 1.5 and not ob_spoofing: vp += 1
                    if "EMA صاعد" in ema_sig:   vp += 1
                    if "تسارع" in accel_sig:    vp += 1
                    if fake_wall:                vp -= 4
                    elif ob_spoofing:            vp -= 2

                    if fake_wall:
                        truth_verdict = "🪤 *جدار وهمي — البيع الفعلي يتجاوز الأوامر المعلّقة، احذر!*"
                    elif hidden_accum:
                        truth_verdict = "🔍 *تراكم مخفي — شراء صامت يمتص عروض البيع بهدوء*"
                    elif vp >= 9:
                        truth_verdict = "✅ *ضغط شراء حقيقي قوي جداً — ثقة عالية*"
                    elif vp >= 6:
                        truth_verdict = "✅ *إشارة موثوقة — ضغط شراء حقيقي مؤكَّد*"
                    elif vp >= 3:
                        truth_verdict = "🟡 *إشارة معقولة — دخول بحذر مع وقف ضيق*"
                    else:
                        truth_verdict = "🟠 *إشارة ضعيفة — انتظر تأكيداً إضافياً*"

                    # ── تنسيقات ───────────────────────────────────────────
                    def fmt_vol(v):
                        if v >= 1_000_000: return f"${v/1_000_000:.2f}M"
                        if v >= 1_000:     return f"${v/1_000:.1f}K"
                        return f"${v:.0f}"

                    vs_5s_txt  = (f"*{vs_5s:.1f}x* 🔥" if vs_5s >= BOOM_THRESHOLD
                                  else f"*{vs_5s:.1f}x*" if vs_5s > 0 else "_جارٍ الجمع…_")
                    vs_5m_txt  = f"*{trig_val:.1f}x*" if ("انفجار" in trig_lbl or "موجة" in trig_lbl) else "—"
                    daily_chg_txt = (f"*+{change_pct:.1f}%* 🚀" if change_pct >= 30
                                     else f"*+{change_pct:.1f}%*" if change_pct > 0
                                     else f"*{change_pct:.1f}%*")
                    vs_1h_txt  = f"*{vs_1h:.1f}x*"   if vs_1h  > 0 else "_جارٍ الجمع…_"
                    vs_30m_txt = f"*{vs_30m:.1f}x*"  if vs_30m > 0 else "_جارٍ الجمع…_"

                    tfi_bar    = "🟢" * round(tfi * 10) + "🔴" * (10 - round(tfi * 10))

                    # سرعة التنفيذ
                    vel_txt = (f"*{velocity:.1f}* صفقة/ث 🚀" if velocity >= 5
                               else f"*{velocity:.1f}* صفقة/ث ⚡" if velocity >= 2
                               else f"*{velocity:.1f}* صفقة/ث")

                    # تآكل الجدار
                    we_pct = wall_erosion * 100
                    if wall_erosion > 0.05:
                        we_txt = f"*{we_pct:.1f}%/ث* 🔥 يُؤكَل بسرعة"
                    elif wall_erosion > 0.01:
                        we_txt = f"*{we_pct:.1f}%/ث* ⚡ يتناقص"
                    elif wall_erosion < -0.02:
                        we_txt = f"*{we_pct:.1f}%/ث* ⚠️ يتضخّم (مشبوه)"
                    else:
                        we_txt = f"*{we_pct:.1f}%/ث* ➡️ مستقر"

                    ob_status  = "⚠️ مشبوه" if (ob_spoofing or fake_wall) else "✅"
                    ob_line    = (f"  📖 الجدار المعلَّق: شراء *{fmt_vol(bids_usdt)}* / بيع *{fmt_vol(asks_usdt)}* — *{ob_ratio:.2f}x* {ob_status}"
                                  if ob_ratio > 0
                                  else f"  📖 دفتر الأوامر: ⚠️ تعذّر الفحص")

                    msg = (
                        f"{header}\n\n"
                        f"{recheck_note}"
                        f"🪙 *العملة:* #{symbol}\n"
                        f"🏆 *قوة الإشارة:* {sig_grade}  `{sig_bar}` _{sig_pts_clamped}/10_\n\n"
                        f"📊 *قوة الحجم مقارنةً بالمعدل:*\n"
                        f"  🔴 آخر 5 ثواني:  {vs_5s_txt}\n"
                        f"  ⚡ آخر 5 دقائق:  {vs_5m_txt}\n"
                        f"  🕐 آخر 30 دقيقة: {vs_30m_txt}\n"
                        f"  🕑 آخر ساعة:     {vs_1h_txt}\n"
                        f"  🗓 آخر 24 ساعة:  *{vs_24h:.1f}x*\n\n"
                        f"📡 *مؤشرات السعر:*\n"
                        f"  {ema_sig}\n"
                        f"  {accel_sig}\n\n"
                        f"🔬 *الصفقات الفعلية المُنفَّذة (بالحجم):*\n"
                        f"  🟢 شراء فعلي:  *{fmt_vol(buy_vol)}*\n"
                        f"  🔴 بيع فعلي:   *{fmt_vol(sell_vol)}*\n"
                        f"  📊 اختلال التدفق (TFI): *{tfi*100:.1f}%* شراء\n"
                        f"  {tfi_bar}\n"
                        f"  🔥 تسارع الشراء الأحدث: *{recent_ratio*100:.1f}%*\n\n"
                        f"⚡ *سرعة التنفيذ (Velocity):*  {vel_txt}\n\n"
                        f"🧱 *تآكل الجدار السعري (Wall Erosion):*\n"
                        f"  {we_txt}\n"
                        f"{ob_line}\n\n"
                        f"🔭 *مؤشر الحقيقة السعرية:*\n"
                        f"  {truth_verdict}\n\n"
                        f"💰 *سعر الدخول:* `${price:,.6f}`\n"
                        f"📊 *حجم 24h:* ${daily_vol:,.0f} USDT  |  📈 التغيير: {daily_chg_txt}\n\n"
                        f"🎯 *خطة الخروج:*\n"
                        f"🟢 *TP (+0.8%):* `${tp:,.6f}`\n"
                        f"🔴 *SL (-0.5%):* `${sl:,.6f}`\n\n"
                        f"🔗 [افتح الرسم البياني]({link})"
                    )

                    await asyncio.to_thread(send_telegram, msg)
                    last_alert_time[symbol] = now
                    total_signals += 1
                    tag = "⭐ مميزة" if is_recheck else "⚡ إشارة"
                    print(f"{tag}: {symbol} | {trig_lbl} {trig_val:.1f}x | {status} ✅")

            cycle += 1
            if cycle % 20 == 0:
                recent = sum(1 for t in last_alert_time.values() if now - t < 3600)
                print(f"📊 دورة #{cycle} | عملات: {tracked} | إشارات/ساعة: {recent}")

            await asyncio.sleep(POLL_INTERVAL)

        except ConnectionError as e:
            # حظر IP من Binance — نستخرج وقت الانتظار من الرسالة
            err_str = str(e)
            try:
                wait_sec = float(err_str.split(':')[1])
            except Exception:
                wait_sec = 65.0
            wait_sec = max(5.0, min(wait_sec, 1800.0))
            print(f"🚫 Binance حظر IP! انتظار {wait_sec:.0f}ث تلقائياً...")
            await asyncio.sleep(wait_sec)
        except Exception as e:
            print(f"⚠️ خطأ: {e}")
            await asyncio.sleep(5)


async def main():
    await asyncio.gather(
        scalping_loop(),
        telegram_commands_loop()
    )


if __name__ == "__main__":
    keep_alive()
    asyncio.run(main())
