"""
bot.py — живой сигнальный бот стратегии «Токио» → Telegram.
=============================================================
Запускается GitHub Actions «дежурством»: каждые 30 секунд круглосуточно (см. bot.yml).
Логика = индикатор tokyo_strategy.pine / tokyo_backtest.py (CONFIG «как в бэктесте»):
Токио → перекрытие (5m) → свинг на H1 в окне London с буфером → HTF-фильтры D1
(BOS 3/4 + синхронный свинг ≤5) → лимитка (тейк 210% / стоп 190% от H2-L2) →
исполнение / TP / SL / закрытие по свече 23:00.

Ведение сделки — ТОЧНО как в индикаторе (он считает по часовым свечам):
  • исполнение, стоп и тейк проверяются по часовым свечам с 11:00 до 22:00;
    если в одной часовой свече задеты и стоп, и тейк — засчитывается СТОП;
    если в часе исполнения задет стоп (даже раньше исполнения) — тоже СТОП;
  • свеча 23:00 уже не проверяется на стоп/тейк: позиция закрывается
    по ЗАКРЫТИЮ свечи 23:00 (то есть по цене в 00:00), как метка «ЗАКРЫТО 23:00».
  Внутри часа бот смотрит 5m-свечи, чтобы присылать события сразу:
  стоп — сразу (у стопа приоритет, итог часа уже не изменится), тейк — сразу
  предупреждением, а окончательно — на закрытии часа, если стоп в этом часе не задет.

Каждый запуск заново считает день по закрытым свечам и шлёт в Telegram только НОВЫЕ
события (что уже отправлено — хранится в state.json). Пропущенные запуски догоняются,
итог вчерашнего дня досчитывается после полуночи. Запоздавшие сообщения помечаются.

Переменные окружения (секреты GitHub):
    TG_TOKEN  — токен Telegram-бота
    TG_CHAT   — chat_id получателей через запятую (первый — владелец; всем идут сигналы и сбои,
                кнопка отвечает тому, кто нажал)
    TG_CHAT_EXTRA — (необязательно) дополнительные получатели, так же через запятую
    PROXIES   — список HTTP-прокси, по одному в строке. Форматы:
                  логин:пароль@host:port
                  host:port:логин:пароль
                  host:port
                  http://...   (socks5 не поддерживается стандартной библиотекой — пропускается)

Запуск локально:  python bot.py           (рабочий режим)
                  python bot.py --test    (разбор дня + статус, без записи состояния)
Только стандартная библиотека Python.
"""

import json, os, re, sys, time, random, hashlib, traceback, urllib.request, urllib.parse, urllib.error
from datetime import datetime, timezone, timedelta

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

MSK = timezone(timedelta(hours=3))
SYMBOL = "BTCUSDT"
FAPI = "https://fapi.binance.com/fapi/v1/"
HERE = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(HERE, "state.json")
H, M5, D1 = 3_600_000, 300_000, 86_400_000

# ---- Настройки стратегии: «как в бэктесте» (tokyo_backtest.py → CONFIG). НЕ МЕНЯТЬ без решения автора. ----
CFG = {
    "tokyo": (3, 10), "london": (10, 15), "deadlineHour": 23,
    "breachBufPts": 0.0,                 # буфер перекрытия (пункты)
    "swingBufPct": 0.0341,               # буфер подтверждения свинга, % от цены
    "tpPct": 210.0, "slPct": 190.0,      # тейк / стоп, % от размера пивотной свечи (H2-L2)
    "htfMode": "BOS",                    # HTF-фильтр тренда: "off" | "BOS"
    "htfPivotL": 3, "htfPivotR": 4,      # BOS: пивот слева / справа (D1)
    "htfSwingFilterOn": True,            # синхронный D1-свинг
    "htfSwingLookback": 5,               # окно давности D1-свинга, дней
}

# ---- Настройки самого бота (на стратегию не влияют) ----
APPROACH_PCT = 30.0      # «цена подходит к лимитке»: до входа ≤ 30% размера пивотной свечи H2-L2
LATE_MIN = 10            # событие старше N минут → пометка «сообщение с опозданием»
RUN_BUDGET_S = 240       # весь запуск укладывается в 4 минуты (GitHub убивает задачу через 10)
ERR_GRACE_MIN = 10       # о сбое сообщаем, только если он длится дольше N минут
ERR_REPEAT_MIN = 60      # повторно напоминать о той же ошибке не чаще раза в час
FINAL_KEYS = {"rest", "noswing", "blocked", "result", "close23", "cancel"}


class ProxyError(Exception): pass      # ни один прокси не дал ответа
class DataError(Exception): pass       # биржа вернула ошибку / неполные или битые данные
class TgError(Exception): pass         # Telegram не принял сигнал


_DEADLINE = [time.time() + RUN_BUDGET_S]
def time_left(): return _DEADLINE[0] - time.time()


# ============================ время ============================
def msk(ms): return datetime.fromtimestamp(ms / 1000, tz=MSK)
def utcdate(ms): return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).date()
def hhmm(ms): return msk(ms).strftime("%H:%M")
def px(v): return f"{v:,.1f}".replace(",", " ")
def now_ms(): return int(time.time() * 1000)


# ============================ прокси ============================
def norm_proxy(line):
    s = line.strip()
    if not s or s.startswith("#"):
        return None
    scheme = "http"
    if "://" in s:
        scheme, s = s.split("://", 1)
        scheme = scheme.lower()
    if "@" in s:                                   # логин:пароль@host:port
        cred, hp = s.rsplit("@", 1)
        return f"{scheme}://{cred}@{hp}"
    p = s.split(":")
    if len(p) == 4:                                # host:port:логин:пароль
        return f"{scheme}://{p[2]}:{p[3]}@{p[0]}:{p[1]}"
    if len(p) == 2:                                # host:port
        return f"{scheme}://{p[0]}:{p[1]}"
    return None


def load_proxies(raw):
    """Список прокси вида {"n": номер, "url": ..., "h": короткий хеш}. В логах — только номер."""
    out = []
    for line in raw.splitlines():
        p = norm_proxy(line)
        if p is None:
            continue
        if not p.startswith(("http://", "https://")):
            print(f"  прокси со схемой «{p.split('://')[0]}» пропущен: поддерживаются только http-прокси")
            continue
        out.append({"n": len(out) + 1, "url": p, "h": hashlib.sha256(p.encode()).hexdigest()[:12]})
    return out


def plabel(p): return "напрямую" if p is None else f"прокси #{p['n']}"


def http_json(url, proxies, st, rounds=3, pause=10):
    """Перебирает прокси (последний удачный — первым), пока какой-то не ответит.
    Укладывается в общий лимит времени запуска. Адреса и пароли прокси в лог не пишутся."""
    order = proxies[:] if proxies else [None]
    random.shuffle(order)
    good = st.get("proxy_ok")
    order.sort(key=lambda p: 0 if (p and p["h"] == good) else 1)
    errors = []
    for r in range(rounds):
        for p in order:
            left = time_left()
            if left < 3:
                raise ProxyError("вышло время запуска; " + "; ".join(errors[-6:]))
            try:
                handlers = [urllib.request.ProxyHandler({"http": p["url"], "https": p["url"]})] if p else []
                opener = urllib.request.build_opener(*handlers)
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                with opener.open(req, timeout=min(15, left)) as resp:
                    data = json.loads(resp.read().decode())
                if p:
                    st["proxy_ok"] = p["h"]
                print(f"  данные получены ({plabel(p)})")
                return data
            except urllib.error.HTTPError as e:
                try:
                    body = json.loads(e.read().decode())
                except Exception:
                    body = None
                # настоящая ошибка Binance (в ответе JSON с code/msg) — дело в запросе, а не в прокси
                if isinstance(body, dict) and "code" in body and "msg" in body \
                        and e.code not in (403, 418, 429, 451):
                    raise DataError(f"Binance отклонил запрос (HTTP {e.code}): {body['msg']}")
                errors.append(f"{plabel(p)} → HTTP {e.code}")
            except Exception as e:
                errors.append(f"{plabel(p)} → {type(e).__name__}")
            print(f"  {errors[-1]}, пробую следующий")
        if r < rounds - 1:
            s = min(pause, time_left() - 5)
            if s > 0:
                time.sleep(s)
    raise ProxyError("ни один прокси не ответил: " + "; ".join(errors[-6:]))


def klines(interval, start_ms, end_ms, proxies, st, limit=1500):
    q = urllib.parse.urlencode({"symbol": SYMBOL, "interval": interval,
                                "startTime": start_ms, "endTime": end_ms, "limit": limit})
    rows = http_json(FAPI + "klines?" + q, proxies, st)
    if not isinstance(rows, list) or any(not isinstance(k, list) or len(k) < 5 for k in rows):
        raise DataError(f"вместо свечей {interval} пришёл неожиданный ответ: {str(rows)[:200]}")
    try:
        return [{"t": int(k[0]), "o": float(k[1]), "h": float(k[2]), "l": float(k[3]), "c": float(k[4])}
                for k in rows]
    except (TypeError, ValueError) as e:
        raise DataError(f"битые свечи {interval}: {e}")


def closed_series(interval, step, start, end_excl, now, proxies, st):
    """Закрытые свечи [start, end_excl) с проверкой, что пришли ВСЕ — без дыр и без отставания."""
    if now < start + step:
        return []
    rows = klines(interval, start, min(end_excl, now) - 1, proxies, st)
    rows = sorted({r["t"]: r for r in rows if start <= r["t"] < end_excl and r["t"] + step <= now}.values(),
                  key=lambda r: r["t"])
    last_exp = min((now // step) * step - step, end_excl - step)
    exp_n = (last_exp - start) // step + 1
    ts = [r["t"] for r in rows]
    if len(ts) != exp_n or ts[0] != start or ts[-1] != last_exp:
        got = f"{hhmm(ts[0])}–{hhmm(ts[-1])}" if ts else "ничего"
        raise DataError(f"неполные свечи {interval}: получено {len(ts)} из {exp_n} "
                        f"(нужно {hhmm(start)}–{hhmm(last_exp)} МСК, пришло {got})")
    return rows


def live_price(proxies, st):
    tick = http_json(FAPI + f"ticker/price?symbol={SYMBOL}", proxies, st)
    try:
        return float(tick["price"])
    except Exception:
        raise DataError(f"вместо цены пришёл неожиданный ответ: {str(tick)[:200]}")


# ============================ Telegram ============================
BTN = "Что сейчас по индикатору?"
KEYBOARD = json.dumps({"keyboard": [[{"text": BTN}]], "resize_keyboard": True, "is_persistent": True},
                      ensure_ascii=False)


def tg_call(token, method, params, timeout=20):
    url = f"https://api.telegram.org/bot{token}/{method}"
    data = urllib.parse.urlencode(params).encode()
    with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=timeout) as r:
        return json.loads(r.read().decode())


def _tg_post(token, params):
    """(ok, описание ошибки). При 429 ждёт сколько скажет Telegram и пробует ещё раз."""
    for attempt in range(2):
        try:
            r = tg_call(token, "sendMessage", params)
            return bool(r.get("ok")), r.get("description", "")
        except urllib.error.HTTPError as e:
            try:
                d = json.loads(e.read().decode())
            except Exception:
                d = {}
            wait = (d.get("parameters") or {}).get("retry_after")
            if e.code == 429 and attempt == 0 and wait and wait <= 30:
                time.sleep(wait)
                continue
            return False, f"HTTP {e.code}: {d.get('description', '')}"
        except Exception as e:
            return False, f"{type(e).__name__}: {e}"
    return False, "HTTP 429: слишком много запросов"


def strip_html(t):
    t = re.sub(r"<[^>]+>", "", t)
    return t.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")


def split_text(text, n=3900):
    """Режет длинный текст по абзацам, чтобы не разорвать HTML-тег."""
    parts, cur = [], ""
    for para in text.split("\n\n"):
        if len(para) > n:                              # огромный абзац — режем как простой текст
            para = strip_html(para)
            while len(para) > n:
                parts.append(html_escape(para[:n])); para = para[n:]
            para = html_escape(para)
        if cur and len(cur) + 2 + len(para) > n:
            parts.append(cur); cur = para
        else:
            cur = f"{cur}\n\n{para}" if cur else para
    if cur:
        parts.append(cur)
    return parts


TG_LAST_ERR = [""]


def tg_send(token, chat, text):
    """Отправить сообщение (с кнопкой под клавиатурой). True — если Telegram принял."""
    if not token or not chat:
        print("  (TG_TOKEN/TG_CHAT не заданы — сообщение не отправлено)")
        return False
    for chunk in split_text(text):
        base = {"chat_id": chat, "disable_web_page_preview": "true", "reply_markup": KEYBOARD}
        ok, desc = _tg_post(token, {**base, "text": chunk, "parse_mode": "HTML"})
        if not ok and ("parse" in desc.lower() or "entit" in desc.lower()):
            print("  Telegram не разобрал разметку — отправляю простым текстом:", desc)
            ok, desc = _tg_post(token, {**base, "text": strip_html(chunk)})
        if not ok:
            print("  Telegram не принял сообщение:", desc)
            TG_LAST_ERR[0] = desc
            return False
    return True


def parse_chats(raw):
    out = []
    for c in re.split(r"[,;\s]+", raw or ""):
        if c and c not in out:
            out.append(c)
    return out


def tg_broadcast(token, chats, text):
    """Отправить всем. Возвращает список чатов, которым НЕ доставлено."""
    return [c for c in chats if not tg_send(token, c, text)]


def tg_requests(token, chats, st):
    """Забирает новые сообщения боту. Возвращает (чаты, просившие статус, чаты с /start)."""
    if not token:
        return [], []
    try:
        r = tg_call(token, "getUpdates", {"offset": st.get("tg_offset", 0), "timeout": 0,
                                          "allowed_updates": '["message"]'})
    except Exception as e:
        print("  getUpdates не удался:", type(e).__name__, getattr(e, "code", ""))
        return [], []
    want, start = [], []
    for u in r.get("result", []):
        st["tg_offset"] = u["update_id"] + 1
        m = u.get("message") or {}
        cid = str(m.get("chat", {}).get("id"))
        if cid not in chats:                                    # чужие чаты игнорируем
            print("  сообщение из чата, которого нет в TG_CHAT — пропущено")
            continue
        t = (m.get("text") or "").strip()
        if t.startswith("/start") and cid not in start:
            start.append(cid)
        if (t == BTN or t.startswith("/status") or t.startswith("/start")) and cid not in want:
            want.append(cid)
    return want, start


# ============================ HTF D1 (копия compute_htf из tokyo_backtest.py) ============================
def compute_htf(daily, cfg):
    n = len(daily); Hh = [d["h"] for d in daily]; Lo = [d["l"] for d in daily]; C = [d["c"] for d in daily]
    L, R = cfg["htfPivotL"], cfg["htfPivotR"]
    def ph(p):
        if p - L < 0 or p + R >= n: return None
        v = Hh[p]; return None if any(Hh[j] >= v for j in range(p - L, p + R + 1) if j != p) else v
    def pl(p):
        if p - L < 0 or p + R >= n: return None
        v = Lo[p]; return None if any(Lo[j] <= v for j in range(p - L, p + R + 1) if j != p) else v
    trends = [0] * n; lastPH = lastPL = None; trend = 0
    for d in range(n):
        p = d - R
        if p >= 0:
            a = ph(p); b = pl(p)
            if a is not None: lastPH = a
            if b is not None: lastPL = b
        if d >= 1:
            c = C[d - 1]
            if lastPH is not None and c > lastPH: trend = 1
            elif lastPL is not None and c < lastPL: trend = -1
        trends[d] = trend
    def cV(d): return d >= 3 and Lo[d - 2] < Lo[d - 3] and Lo[d - 2] < Lo[d - 1]
    def cH(d): return d >= 3 and Hh[d - 2] > Hh[d - 3] and Hh[d - 2] > Hh[d - 1]
    vbs = [None] * n; hbs = [None] * n; cv = ch = None
    for d in range(n):
        cv = 0 if cV(d) else (cv + 1 if cv is not None else None)
        ch = 0 if cH(d) else (ch + 1 if ch is not None else None)
        vbs[d] = cv; hbs[d] = ch
    exp = {}
    for d in range(n):
        exp[utcdate(daily[d]["t"]) + timedelta(days=1)] = {"bos": trends[d], "vbs": vbs[d], "hbs": hbs[d]}
    return exp


def bos_word(b): return {1: "вверх ⬆️", -1: "вниз ⬇️"}.get(b, "не определён")
def pct(d, base): return f"{d / base * 100:+.2f}%"


# ============================ разбор дня ============================
def add_final(ev, info, item):
    """Итоговое событие дня/сделки — и в список, и в состояние дня."""
    ev.append(item); info["final"] = item[1]


def evaluate(h1, m5, htf, now_ms, day0_ms, cfg=CFG, info=None, price=None):
    """h1 — закрытые часовые свечи дня 03:00–15:00, m5 — закрытые 5m-свечи 10:00–24:00.
    price — текущая цена (для «цена подходит к лимитке»), можно None.
    Возвращает список (ключ, текст, время_события_ms). В info — состояние дня для кнопки."""
    ev = []
    info = {} if info is None else info
    tk_s, tk_e = cfg["tokyo"]; ln_s, ln_e = cfg["london"]
    hr = lambda ms: msk(ms).hour
    t_london_end = day0_ms + ln_e * H
    t_deadline = day0_ms + cfg["deadlineHour"] * H

    # --- 1. Уровни Токио (7 часовых свечей 03:00..09:00) ---
    tok = [b for b in h1 if tk_s <= hr(b["t"]) < tk_e]
    if tok:
        info.update(tok_n=len(tok), tok_hi=max(b["h"] for b in tok), tok_lo=min(b["l"] for b in tok))
    if len(tok) < tk_e - tk_s:
        return ev
    ATH = max(b["h"] for b in tok); ATL = min(b["l"] for b in tok)
    info.update(ATH=ATH, ATL=ATL)
    ex_today = htf.get(utcdate(day0_ms + 12 * H)) or {}
    ev.append(("levels",
               f"🗼 <b>Уровни Токио</b> (03:00–10:00)\n"
               f"ATH: <b>{px(ATH)}</b>\nATL: <b>{px(ATL)}</b>\n"
               f"Диапазон: {px(ATH - ATL)}\n"
               f"Тренд D1 (BOS {cfg['htfPivotL']}/{cfg['htfPivotR']}): {bos_word(ex_today.get('bos'))}\n"
               f"Ищем перекрытие с 10:00 до 15:00.", day0_ms + tk_e * H))

    # --- 2. Перекрытие: первая 5m-свеча London, пробившая уровень ---
    br = None; mode = ""
    buf = cfg["breachBufPts"]
    for s in m5:
        if not (ln_s <= hr(s["t"]) < ln_e):
            continue
        if s["h"] > ATH + buf or s["l"] < ATL - buf:
            mode = "short" if s["h"] > ATH + buf else "long"
            br = s
            break
    if br is None:
        if now_ms >= t_london_end:
            info["rest"] = True
            add_final(ev, info, ("rest", "😴 <b>Перекрытия не было</b> до 15:00 — сегодня отдыхаем, сделки нет.",
                                 t_london_end))
        return ev
    info.update(mode=mode, br_t=br["t"])
    if mode == "long":
        ev.append(("breach",
                   f"⬇️ <b>Перекрытие ВНИЗ</b> в {hhmm(br['t'])}–{hhmm(br['t'] + M5)}\n"
                   f"low {px(br['l'])} &lt; ATL {px(ATL)}\n"
                   f"Режим дня: <b>Open daily LONG</b> — ищем лонговый свинг (галочка V) на H1.",
                   br["t"] + M5))
    else:
        ev.append(("breach",
                   f"⬆️ <b>Перекрытие ВВЕРХ</b> в {hhmm(br['t'])}–{hhmm(br['t'] + M5)}\n"
                   f"high {px(br['h'])} &gt; ATH {px(ATH)}\n"
                   f"Режим дня: <b>Open daily SHORT</b> — ищем шортовый свинг (домик Λ) на H1.",
                   br["t"] + M5))

    # --- 3. Свинг на H1 (как simulate в tokyo_backtest.py / индикатор) ---
    br_hour = (br["t"] // H) * H
    fSL = fSH = None
    order = None
    for i in range(2, len(h1)):
        b, pv, fst = h1[i], h1[i - 1], h1[i - 2]
        if b["t"] < br_hour:                      # режим дня ещё не был известен
            continue
        if not (ln_s <= hr(b["t"]) < ln_e and ln_s <= hr(pv["t"]) < ln_e):
            continue
        vConf = hConf = False
        if mode == "long" and pv["l"] < fst["l"] and pv["l"] < b["l"]:
            ok = fSL is None or pv["l"] < fSL
            if fSL is None: fSL = pv["l"]
            if ok: vConf = b["c"] > pv["h"] + pv["h"] * cfg["swingBufPct"] / 100
        elif mode == "short" and pv["h"] > fst["h"] and pv["h"] > b["h"]:
            ok = fSH is None or pv["h"] > fSH
            if fSH is None: fSH = pv["h"]
            if ok: hConf = b["c"] < pv["l"] - pv["l"] * cfg["swingBufPct"] / 100
        if not (vConf or hConf):
            continue

        # HTF-фильтры
        ex = htf.get(utcdate(b["t"]))
        if cfg["htfMode"] == "BOS":
            bos = ex["bos"] if ex else 0
            tOK = (bos == 0) or (vConf and bos == 1) or (hConf and bos == -1)
        else:
            bos = None; tOK = True
        if cfg["htfSwingFilterOn"]:
            vb = ex["vbs"] if ex else None; hb = ex["hbs"] if ex else None
            sOK = (vConf and vb is not None and vb <= cfg["htfSwingLookback"]) or \
                  (hConf and hb is not None and hb <= cfg["htfSwingLookback"])
        else:
            vb = hb = None; sOK = True

        side = "ЛОНГ (галочка V)" if vConf else "ШОРТ (домик Λ)"
        conf_t = f"{hhmm(pv['t'])} (пивот), подтверждён закрытием свечи {hhmm(b['t'])}–{hhmm(b['t'] + H)}"
        if not (tOK and sOK):
            why = []
            if not tOK: why.append(f"тренд D1 (BOS) {bos_word(bos)} против направления")
            if not sOK:
                bars = vb if vConf else hb
                why.append(f"нет синхронного D1-свинга за {cfg['htfSwingLookback']} дн. "
                           f"(последний: {'нет' if bars is None else str(bars) + ' дн. назад'})")
            info["blocked"] = True
            add_final(ev, info, ("blocked",
                                 f"🚫 <b>Свинг {side} отсеян фильтром</b>\n{conf_t}\n"
                                 f"Причина: {'; '.join(why)}.\nСегодня сделки не будет.", b["t"] + H))
            return ev

        h2, l2 = pv["h"], pv["l"]; rng = h2 - l2
        slD = rng * cfg["slPct"] / 100; tpD = rng * cfg["tpPct"] / 100
        if vConf:
            E = h2; SL = h2 - slD; TP = h2 + tpD
        else:
            E = l2; SL = l2 + slD; TP = l2 - tpD
        order = {"long": vConf, "E": E, "SL": SL, "TP": TP, "t": b["t"] + H, "risk": slD, "rng": rng}
        info["order"] = order
        kind = "BUY LIMIT" if vConf else "SELL LIMIT"
        ev.append(("order",
                   f"📌 <b>СИГНАЛ: {kind}</b> — свинг {side}\n{conf_t}\n\n"
                   f"Вход (лимит): <b>{px(E)}</b>\n"
                   f"Стоп: <b>{px(SL)}</b>  (−{px(slD)})\n"
                   f"Тейк: <b>{px(TP)}</b>  (+{px(tpD)})\n"
                   f"Размер пивотной свечи H2−L2: {px(rng)}\n"
                   f"Ордер живёт до 23:00 МСК.", b["t"] + H))
        break

    if order is None:
        if now_ms >= t_london_end:
            info["noswing"] = True
            add_final(ev, info, ("noswing", "🤷 <b>Подтверждённого свинга не было</b> в окне London — сегодня сделки нет.",
                                 t_london_end))
        return ev

    # --- 4. Жизнь ордера — по часовым свечам, как в индикаторе (5m — только чтобы сообщать раньше) ---
    E, SL, TP, L_ = order["E"], order["SL"], order["TP"], order["long"]
    rr = cfg["tpPct"] / cfg["slPct"]
    by_hour = {}
    for s in m5:
        by_hour.setdefault((s["t"] // H) * H, []).append(s)
    touchE = lambda s: s["l"] <= E if L_ else s["h"] >= E
    touchSL = lambda s: s["l"] <= SL if L_ else s["h"] >= SL
    touchTP = lambda s: s["h"] >= TP if L_ else s["l"] <= TP
    filled = False; closest = None
    hour = order["t"]
    while hour < t_deadline:
        cs = by_hour.get(hour, [])
        closed = hour + H <= now_ms
        if not cs and not closed:
            break                                          # этот час ещё не начался
        if not filled:
            fc = next((s for s in cs if touchE(s)), None)
            for s in (cs if fc is None else cs[:cs.index(fc)]):
                d = (s["l"] - E) if L_ else (E - s["h"])
                closest = d if closest is None else min(closest, d)
            if fc is not None:
                filled = True
                info.update(filled=True, fill_t=fc["t"])
                ev.append(("fill", f"✅ <b>Лимитка исполнилась</b> в {hhmm(fc['t'])}–{hhmm(fc['t'] + M5)} по {px(E)}.\n"
                                   f"Стоп {px(SL)} · Тейк {px(TP)}", fc["t"] + M5))
        if filled:
            slc = next((s for s in cs if touchSL(s)), None)
            tpc = next((s for s in cs if touchTP(s)), None)
            if slc is not None:                        # у стопа приоритет — итог часа уже не изменится
                note = ""
                if tpc is not None:
                    note = "\nТейк в этом часе тоже был задет, но по правилам индикатора в одной часовой свече приоритет у стопа."
                elif slc["t"] < info["fill_t"]:
                    note = "\nПо правилам индикатора исполнение и стоп в одной часовой свече = стоп."
                add_final(ev, info, ("result", f"🛑 <b>СТОП</b> в {hhmm(slc['t'])}–{hhmm(slc['t'] + M5)} по {px(SL)}. "
                                               f"Итог: <b>−1.00R</b>{note}", slc["t"] + M5))
                return ev
            if tpc is not None:
                if closed:
                    add_final(ev, info, ("result", f"🎯 <b>ТЕЙК</b> по {px(TP)} (задет в {hhmm(tpc['t'])}–{hhmm(tpc['t'] + M5)}, "
                                                   f"часовая свеча закрылась без стопа). Итог: <b>+{rr:.2f}R</b>", hour + H))
                    return ev
                info["tp_touch"] = tpc["t"]; info["tp_hour_end"] = hour + H
                ev.append(("tp_touch", f"🎯 <b>Цена дошла до тейка</b> {px(TP)} в {hhmm(tpc['t'])}–{hhmm(tpc['t'] + M5)}.\n"
                                       f"По правилам индикатора тейк засчитается на закрытии часа в {hhmm(hour + H)}, "
                                       f"если до этого в этом же часе не будет задет стоп {px(SL)}.", tpc["t"] + M5))
                return ev
        if not closed:
            break
        hour += H

    if hour >= t_deadline:                                  # все часы до 23:00 закрыты и проверены
        if not filled:
            add_final(ev, info, ("cancel", "⏰ <b>23:00 — лимитка не исполнилась</b>, ордер отменён. Сделки не было.",
                                 t_deadline))
        else:
            last = by_hour.get(t_deadline, [])
            if now_ms >= t_deadline + H and len(last) == 12:
                c = last[-1]["c"]
                pnl = (c - E) if L_ else (E - c)
                r = pnl / order["risk"] if order["risk"] else 0
                add_final(ev, info, ("close23", f"⏰ <b>ЗАКРЫТО 23:00</b> — как в индикаторе, по закрытию часовой свечи 23:00 "
                                                f"(в 00:00) ~{px(c)}.\n"
                                                f"Итог: <b>{r:+.2f}R</b> ({'+' if pnl >= 0 else '−'}{px(abs(pnl))} пунктов)",
                                     t_deadline + H))
            else:
                info["wait_close"] = True
        return ev

    # --- 5. «Цена подходит к лимитке» ---
    if not filled and now_ms < t_deadline:
        dists = [d for d in (closest, ((price - E) if L_ else (E - price)) if price else None) if d is not None]
        if dists:
            d = min(dists)
            info["near"] = d
            if d <= order["rng"] * APPROACH_PCT / 100:
                where = ("Цена уже на уровне входа — исполнение вот-вот подтвердится." if d <= 0 else
                         f"До входа осталось <b>{px(d)}</b> пунктов ({pct(d, E).lstrip('+')}).")
                ev.append(("approach", f"👀 <b>Цена подходит к лимитке!</b>\n{where}\n"
                                       f"Вход {px(E)} · Стоп {px(SL)} · Тейк {px(TP)}\n"
                                       f"Может скоро исполниться — будьте внимательны.", now_ms))
    return ev


# ============================ «Что сейчас по индикатору?» ============================
def status_text(info, now_ms, day0_ms, price):
    now = msk(now_ms); h = now.hour
    L = [f"🕒 <b>{now:%d.%m %H:%M} МСК</b>", f"💵 BTC сейчас: <b>{px(price)}</b>", ""]
    if h < CFG["tokyo"][0] and now_ms - day0_ms < D1:
        L.append("🌙 Ночь. Сессия Токио начнётся в 03:00, уровни будут в 10:00.")
        return "\n".join(L)
    if "ATH" not in info:
        if "tok_n" in info:
            L.append(f"🗼 <b>Идёт сессия Токио</b> ({info['tok_n']} из 7 часовых свечей закрыто)\n"
                     f"Пока хай окна: {px(info['tok_hi'])}\nПока лой окна: {px(info['tok_lo'])}")
        else:
            L.append("🗼 <b>Идёт сессия Токио</b>, первая часовая свеча ещё не закрылась.")
        L.append("\n⏳ Ждём: закрытия Токио в 10:00 — тогда зафиксируются ATH/ATL.")
        return "\n".join(L)

    ATH, ATL = info["ATH"], info["ATL"]
    L.append(f"🗼 Токио: ATH <b>{px(ATH)}</b> · ATL <b>{px(ATL)}</b>")
    mode = info.get("mode")
    if not mode:
        if info.get("rest"):
            L.append("\n😴 Перекрытия не было — сегодня отдыхаем, сделки нет.")
        else:
            L.append("Перекрытия пока нет.")
            L.append(f"До ATH: {px(ATH - price)} ({pct(ATH - price, price)}) · "
                     f"до ATL: {px(price - ATL)} ({pct(ATL - price, price)})")
            L.append("\n⏳ Ждём: перекрытие Токио (окно до 15:00).")
        return "\n".join(L)

    L.append(f"{'⬇️ Перекрытие ВНИЗ' if mode == 'long' else '⬆️ Перекрытие ВВЕРХ'} в {hhmm(info['br_t'])} → "
             f"режим <b>{'LONG' if mode == 'long' else 'SHORT'}</b>")
    o = info.get("order")
    if info.get("blocked"):
        L.append("\n🚫 Свинг был, но его отсеял HTF-фильтр — сегодня сделки нет.")
        return "\n".join(L)
    if o is None:
        if info.get("noswing"):
            L.append("\n🤷 Подтверждённого свинга в окне London не было — сегодня сделки нет.")
        else:
            nxt = msk((now_ms // H + 1) * H)
            L.append(f"\n⏳ Ждём: подтверждённый {'лонговый свинг (галочка V)' if mode == 'long' else 'шортовый свинг (домик Λ)'} "
                     f"на H1. Ближайшая проверка — закрытие часа в {nxt:%H:%M}. Свинг засчитывается до 15:00.")
        return "\n".join(L)

    E, SL, TP, lg, risk = o["E"], o["SL"], o["TP"], o["long"], o["risk"]
    L.append(f"📌 Лимитка {'BUY' if lg else 'SELL'}: вход <b>{px(E)}</b> · стоп {px(SL)} · тейк {px(TP)}")
    if info.get("final"):
        L.append("\n🏁 Сделка дня завершена:\n" + info["final"])
        return "\n".join(L)
    if not info.get("filled"):
        d = (price - E) if lg else (E - price)
        L.append(f"\n⏳ Ждём: исполнения лимитки. До входа {px(abs(d))} ({pct(abs(d), price)}), "
                 f"цене нужно {'опуститься' if lg else 'подняться'} до {px(E)}. Ордер живёт до 23:00.")
        return "\n".join(L)

    pnl = (price - E) if lg else (E - price)
    to_sl = (price - SL) if lg else (SL - price)
    to_tp = (TP - price) if lg else (price - TP)
    L.append(f"\n✅ <b>В позиции</b> с {hhmm(info['fill_t'])} по {px(E)}")
    L.append(f"💰 Сейчас: <b>{'+' if pnl >= 0 else '−'}{px(abs(pnl))}</b> пунктов · <b>{pnl / risk:+.2f}R</b> · {pct(pnl, E)} к цене входа")
    if info.get("wait_close"):
        L.append("\n⏰ Стоп и тейк больше не проверяются (как в индикаторе). Позиция закрывается "
                 "по закрытию часовой свечи 23:00 — в 00:00.")
        return "\n".join(L)
    L.append(f"🛑 До стопа: {px(to_sl)} ({pct(to_sl, price)})")
    L.append(f"🎯 До тейка: {px(to_tp)} ({pct(to_tp, price)})")
    if info.get("tp_touch"):
        L.append(f"\n🎯 Тейк задет в {hhmm(info['tp_touch'])} — засчитается в {hhmm(info['tp_hour_end'])}, "
                 f"если в этом часе не будет задет стоп.")
    else:
        L.append("\n⏳ Ждём: тейк, стоп или закрытие по свече 23:00 (стоп/тейк — по часовым свечам, как в индикаторе).")
    return "\n".join(L)


# ============================ ошибки ============================
def report_error(st, token, chats, title, detail, now_ms):
    """Сообщает о сбое, только если он длится дольше ERR_GRACE_MIN; напоминает раз в ERR_REPEAT_MIN."""
    err = st.get("err") or {}
    since = err.get("since", now_ms)
    if err.get("title") != title:
        err = {"title": title, "since": since, "last": err.get("last", 0)}
    st["err"] = err
    mins = (now_ms - since) // 60_000
    if mins < ERR_GRACE_MIN:
        print(f"  сбой длится {mins} мин — пока не тревожу (порог {ERR_GRACE_MIN} мин)")
        return
    if now_ms - err.get("last", 0) >= ERR_REPEAT_MIN * 60_000:
        text = (f"⚠️ <b>Бот Токио: сбой</b>\n<b>{title}</b>\nДлится уже ~{mins} мин.\n"
                f"\n<code>{html_escape(detail)[:1500]}</code>\n\n"
                f"Бот продолжает пробовать каждые 30 секунд. Напоминание — раз в {ERR_REPEAT_MIN} мин, "
                f"когда всё починится — пришлю «✅ работает».")
        if len(tg_broadcast(token, chats, text)) < len(chats):
            err["last"] = now_ms


def html_escape(t): return str(t).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ============================ состояние ============================
def load_state():
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else {"sent": {}}
    except Exception:
        return {"sent": {}}


def save_state(st):
    keep = sorted(st.get("sent", {}).keys())[-14:]            # храним 2 недели
    st["sent"] = {k: st["sent"][k] for k in keep}
    st["done"] = sorted(st.get("done", []))[-14:]
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


# ============================ main ============================
def fetch_day(day0, real_now, proxies, st):
    """Закрытые свечи дня: H1 03:00–15:00 и 5m 10:00–24:00 (с проверкой полноты)."""
    day0_ms = int(day0.timestamp() * 1000)
    tk_s = CFG["tokyo"][0]; ln_s, ln_e = CFG["london"]
    h1 = closed_series("1h", H, day0_ms + tk_s * H, day0_ms + ln_e * H, real_now, proxies, st)
    m5 = closed_series("5m", M5, day0_ms + ln_s * H, day0_ms + 24 * H, real_now, proxies, st)
    return h1, m5, day0_ms


def eval_day(day0, real_now, proxies, st, htf):
    """Разбор дня; если висит неисполненная лимитка — ещё раз с текущей ценой (для «подходит к лимитке»)."""
    h1, m5, day0_ms = fetch_day(day0, real_now, proxies, st)
    info = {}
    ev = evaluate(h1, m5, htf, real_now, day0_ms, info=info)
    if info.get("order") and not info.get("filled") and not info.get("final"):
        price = live_price(proxies, st)
        info = {"price": price}
        ev = evaluate(h1, m5, htf, real_now, day0_ms, info=info, price=price)
    return ev, info


def with_late_mark(text, t_ev, real_now):
    late = (real_now - t_ev) // 60_000
    if late >= LATE_MIN:
        return text + f"\n<i>⏱ событие было в {hhmm(t_ev)}, сообщение с опозданием ~{late} мин</i>"
    return text


def run(st, token, chats, proxies, test, ctx):
    real_now = now_ms()
    now = msk(real_now)
    today0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    yday0 = today0 - timedelta(days=1)
    ln_s = CFG["london"][0]
    print(f"Запуск {now:%Y-%m-%d %H:%M} МСК · прокси в списке: {len(proxies)}")

    if test:
        want_status, started = chats[:1], []               # тест — только владельцу, очередь не трогаем
    else:
        want_status, started = tg_requests(token, chats, st)
    ctx["want_status"] = want_status
    for c in started:
        tg_send(token, c, "👋 Бот стратегии Токио на связи.\nСигналы приходят сами (10:00–00:00 МСК), "
                             f"а кнопка «{BTN}» внизу покажет, что происходит прямо сейчас.")

    sent = st.setdefault("sent", {})
    done = st.setdefault("done", [])
    days = []                                              # дни, по которым шлём события
    if test:
        days = [today0 if now.hour >= ln_s else yday0]
    else:
        ykey = yday0.strftime("%Y-%m-%d")
        if ykey in sent and ykey not in done:              # итог вчерашнего дня ещё не прислан
            days.append(yday0)
        if now.hour >= ln_s:
            days.append(today0)
    status_day = days[-1] if test else today0
    need_status_data = want_status and (test or now.hour >= CFG["tokyo"][0])
    if not days and not want_status:
        print("До 10:00 МСК, вчерашний день закрыт, кнопку не нажимали — делать нечего.")
        return

    htf = None
    if days or need_status_data:
        daily = klines("1d", real_now - 400 * D1, real_now, proxies, st)
        daily = [d for d in daily if d["t"] + D1 <= real_now]
        if not daily or daily[-1]["t"] != (real_now // D1) * D1 - D1:
            raise DataError("Binance вернул неполные дневные свечи (нет вчерашней D1)")
        htf = compute_htf(daily, CFG)

    price = None
    status_info = {}
    for day0 in days:
        key = day0.strftime("%Y-%m-%d")
        ev, info = eval_day(day0, real_now, proxies, st, htf)
        price = info.get("price", price)
        if day0 == status_day:
            status_info = info
        day_sent = sent.get(key)
        if not isinstance(day_sent, dict):                 # старый формат (список) — он был у владельца
            day_sent = {c: list(day_sent or []) for c in chats}
        for c in chats:                                    # новый получатель не получает уже прошедшее
            day_sent.setdefault(c, list(day_sent.get(chats[0], [])))
        sent[key] = day_sent
        failed = []
        print(f"{key}: событий {len(ev)}")
        if test:
            lines = [f"🧪 <b>Тест бота Токио</b> — разбор {day0:%d.%m}",
                     f"Прокси в списке: {len(proxies)} · данные Binance получены ✅", ""]
            lines += [t for _, t, _ in ev] or ["Событий пока нет."]
            print("Тест в Telegram:", "✅" if tg_send(token, chats[0], "\n\n".join(lines)) else "НЕ отправлено")
        else:
            for n, c in enumerate(chats, 1):
                new = [(k, t, te) for k, t, te in ev if k not in day_sent[c]]
                if not new:
                    continue
                text = f"<b>BTCUSDT.P · {day0:%d.%m}</b>\n\n" + "\n\n".join(with_late_mark(t, te, real_now) for _, t, te in new)
                if tg_send(token, c, text):
                    day_sent[c].extend(k for k, _, _ in new)
                    print(f"  получатель #{n}: отправлено новых событий {len(new)} ✅")
                elif n > 1 and ("forbidden" in TG_LAST_ERR[0].lower() or "chat not found" in TG_LAST_ERR[0].lower()):
                    print(f"  получатель #{n} ещё не нажал «Старт» или заблокировал бота — пропускаю")
                else:
                    failed.append(n)
            if failed:
                raise TgError(f"Telegram не принял сигнал для получателя #{', #'.join(map(str, failed))}: {TG_LAST_ERR[0]}")
        if not test and any(k in FINAL_KEYS for k, _, _ in ev) and key not in done:
            done.append(key)

    if want_status:
        if need_status_data and status_day not in days:
            status_info = eval_day(status_day, real_now, proxies, st, htf)[1]
        price = price if price is not None else live_price(proxies, st)
        day0_ms = int(status_day.timestamp() * 1000)
        show_now = min(real_now, day0_ms + D1 - 1) if test else real_now
        text = status_text(status_info, show_now, day0_ms, price)
        for c in want_status:
            tg_send(token, c, text)
        print(f"Ответ на кнопку отправлен ({len(want_status)}) ✅")


def main():
    _DEADLINE[0] = time.time() + RUN_BUDGET_S
    test = "--test" in sys.argv
    token = os.environ.get("TG_TOKEN", "").strip()
    chats = parse_chats(os.environ.get("TG_CHAT", "") + "," + os.environ.get("TG_CHAT_EXTRA", "")) or [""]
    proxies = load_proxies(os.environ.get("PROXIES", ""))
    st = load_state()
    started_ms = now_ms()
    ctx = {}
    try:
        run(st, token, chats, proxies, test, ctx)
    except Exception as e:
        if isinstance(e, ProxyError):
            title = "Биржа недоступна: ни один прокси не ответил"
        elif isinstance(e, DataError):
            title = "Биржа вернула ошибку или неполные данные"
        elif isinstance(e, TgError):
            title = "Не удалось отправить сигнал в Telegram"
        else:
            title = f"Внутренняя ошибка бота ({type(e).__name__})"
        print("ОШИБКА:", title, "—", e)
        traceback.print_exc()
        for c in (ctx.get("want_status") or []) if not isinstance(e, TgError) else []:
            tg_send(token, c, f"⚠️ Сейчас не получается ответить: {title}.\n"
                                 f"Бот повторит попытку через минуту — нажмите кнопку ещё раз чуть позже.")
        if not test:
            report_error(st, token, chats, title, e, started_ms)
            save_state(st)
        sys.exit(1)
    if st.get("err") and not test:
        err = st["err"]
        if err.get("last"):                               # о сбое сообщали — сообщаем и о починке
            mins = (started_ms - err["since"]) // 60_000
            if len(tg_broadcast(token, chats, f"✅ <b>Бот Токио снова работает</b>\nСбой «{err['title']}» "
                                f"длился ~{mins} мин. Пропущенные события, если были, уже присланы выше.")) < len(chats):
                st.pop("err", None)
        else:
            st.pop("err", None)                            # короткий сбой — молча забываем
    if not test:
        save_state(st)


if __name__ == "__main__":
    main()
