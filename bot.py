"""
bot.py — живой сигнальный бот стратегии «Токио» → Telegram.
=============================================================
Запускается GitHub Actions каждые 5 минут (10:00–23:55 МСК).
Логика = tokyo_backtest.py (CONFIG «как в бэктесте»): Токио → перекрытие (5m) →
свинг на H1 в окне London с буфером → HTF-фильтры D1 (BOS 3/4 + синхронный свинг ≤5) →
лимитка (тейк 210% / стоп 190% от H2-L2) → исполнение / TP / SL / закрытие 23:00.

Каждый запуск заново считает весь сегодняшний день по закрытым свечам и шлёт в Telegram
только НОВЫЕ события (что уже отправлено — хранится в state.json). Поэтому пропущенные
или запоздавшие запуски GitHub ничего не ломают: следующий запуск догонит и пришлёт всё.

Данные Binance берутся через прокси из секрета PROXIES (по строке на прокси). Если прокси
не отвечает — берётся следующий, и так по кругу, пока какой-то не ответит.

Переменные окружения (секреты GitHub):
    TG_TOKEN  — токен Telegram-бота
    TG_CHAT   — chat_id
    PROXIES   — список прокси, по одному в строке. Форматы:
                  логин:пароль@host:port
                  host:port:логин:пароль
                  http://...  или  socks5://...  (схема необязательна, по умолчанию http)

Запуск локально:  python bot.py           (рабочий режим)
                  python bot.py --test    (показать события дня + тестовое сообщение, без записи состояния)
Только стандартная библиотека Python.
"""

import json, os, sys, time, random, traceback, urllib.request, urllib.parse
from datetime import datetime, timezone, timedelta

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

MSK = timezone(timedelta(hours=3))
SYMBOL = "BTCUSDT"
API = "https://fapi.binance.com/fapi/v1/klines"
HERE = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(HERE, "state.json")
H, M5, D1 = 3_600_000, 300_000, 86_400_000

# ---- Настройки стратегии: «как в бэктесте» (tokyo_backtest.py → CONFIG) ----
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


# ============================ время ============================
def msk(ms): return datetime.fromtimestamp(ms / 1000, tz=MSK)
def utcdate(ms): return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).date()
def hhmm(ms): return msk(ms).strftime("%H:%M")
def px(v): return f"{v:,.1f}".replace(",", " ")


# ============================ прокси ============================
def norm_proxy(line):
    s = line.strip()
    if not s or s.startswith("#"):
        return None
    scheme = "http"
    if "://" in s:
        scheme, s = s.split("://", 1)
    if "@" in s:                                   # логин:пароль@host:port
        cred, hp = s.rsplit("@", 1)
        return f"{scheme}://{cred}@{hp}"
    p = s.split(":")
    if len(p) == 4:                                # host:port:логин:пароль
        return f"{scheme}://{p[2]}:{p[3]}@{p[0]}:{p[1]}"
    if len(p) == 2:                                # host:port
        return f"{scheme}://{p[0]}:{p[1]}"
    return None


def proxy_host(p):
    return "напрямую" if p is None else p.split("@")[-1]


def http_json(url, proxies, rounds=3, pause=15):
    """Перебирает прокси по кругу, пока какой-то не ответит. Пароли в лог не пишутся."""
    order = proxies[:] if proxies else [None]
    random.shuffle(order)
    errors = []
    for r in range(rounds):
        for p in order:
            try:
                handlers = [urllib.request.ProxyHandler({"http": p, "https": p})] if p else []
                opener = urllib.request.build_opener(*handlers)
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                with opener.open(req, timeout=20) as resp:
                    data = json.loads(resp.read().decode())
                print(f"  данные получены через {proxy_host(p)}")
                return data
            except Exception as e:
                code = getattr(e, "code", None)
                # 4xx (кроме блока/лимитов/авторизации прокси) — ошибка самого запроса, прокси тут ни при чём
                if code and 400 <= code < 500 and code not in (403, 407, 418, 429, 451):
                    raise ValueError(f"Binance отклонил запрос (HTTP {code}): {url}") from e
                errors.append(f"{proxy_host(p)} → {code or type(e).__name__}")
                print(f"  прокси {proxy_host(p)} не ответил ({code or type(e).__name__}), пробую следующий")
        if r < rounds - 1:
            time.sleep(pause)
    raise RuntimeError("все прокси не ответили: " + "; ".join(errors[-6:]))


def klines(interval, start_ms, end_ms, proxies, limit=1500):
    q = urllib.parse.urlencode({"symbol": SYMBOL, "interval": interval,
                                "startTime": start_ms, "endTime": end_ms, "limit": limit})
    rows = http_json(API + "?" + q, proxies)
    return [{"t": int(k[0]), "o": float(k[1]), "h": float(k[2]), "l": float(k[3]), "c": float(k[4])}
            for k in rows]


# ============================ Telegram ============================
BTN = "Что сейчас по индикатору?"
KEYBOARD = json.dumps({"keyboard": [[{"text": BTN}]], "resize_keyboard": True, "is_persistent": True},
                      ensure_ascii=False)


def tg_call(token, method, params, timeout=20):
    url = f"https://api.telegram.org/bot{token}/{method}"
    data = urllib.parse.urlencode(params).encode()
    with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=timeout) as r:
        return json.loads(r.read().decode())


def tg_send(token, chat, text):
    """Отправить сообщение (с кнопкой под клавиатурой). True — если Telegram принял."""
    if not token or not chat:
        print("  (TG_TOKEN/TG_CHAT не заданы — сообщение не отправлено)")
        return False
    for chunk in [text[i:i + 3900] for i in range(0, len(text), 3900)]:
        try:
            r = tg_call(token, "sendMessage", {"chat_id": chat, "text": chunk, "parse_mode": "HTML",
                                               "disable_web_page_preview": "true", "reply_markup": KEYBOARD})
            if not r.get("ok"):
                return False
        except Exception as e:
            print("  ошибка Telegram:", getattr(e, "code", ""), e)
            return False
    return True


def tg_requests(token, chat, st):
    """Забирает новые сообщения боту. Возвращает (нужен_статус, был_/start)."""
    if not token:
        return False, False
    try:
        r = tg_call(token, "getUpdates", {"offset": st.get("tg_offset", 0), "timeout": 0,
                                          "allowed_updates": '["message"]'})
    except Exception as e:
        print("  getUpdates не удался:", e)
        return False, False
    want = start = False
    for u in r.get("result", []):
        st["tg_offset"] = u["update_id"] + 1
        m = u.get("message") or {}
        if str(m.get("chat", {}).get("id")) != str(chat):      # чужие чаты игнорируем
            continue
        t = (m.get("text") or "").strip()
        if t.startswith("/start"):
            start = True
        if t == BTN or t.startswith("/status") or t.startswith("/start"):
            want = True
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


# ============================ разбор сегодняшнего дня ============================
def add_final(ev, info, item):
    """Итоговое событие сделки (TP/SL/23:00) — и в список, и в состояние дня."""
    ev.append(item); info["final"] = item[1]


def evaluate(h1, m5, htf, now_ms, day0_ms, cfg=CFG, info=None):
    """h1/m5 — только ЗАКРЫТЫЕ свечи сегодняшнего дня. Возвращает список (ключ, текст).
    В info складывается текущее состояние дня (для кнопки «Что сейчас по индикатору?»)."""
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
               f"Ищем перекрытие с 10:00 до 15:00."))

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
            ev.append(("rest", "😴 <b>Перекрытия не было</b> до 15:00 — сегодня отдыхаем, сделки нет."))
        return ev
    info.update(mode=mode, br_t=br["t"])
    if mode == "long":
        ev.append(("breach",
                   f"⬇️ <b>Перекрытие ВНИЗ</b> в {hhmm(br['t'])}–{hhmm(br['t'] + M5)}\n"
                   f"low {px(br['l'])} &lt; ATL {px(ATL)}\n"
                   f"Режим дня: <b>Open daily LONG</b> — ищем лонговый свинг (галочка V) на H1."))
    else:
        ev.append(("breach",
                   f"⬆️ <b>Перекрытие ВВЕРХ</b> в {hhmm(br['t'])}–{hhmm(br['t'] + M5)}\n"
                   f"high {px(br['h'])} &gt; ATH {px(ATH)}\n"
                   f"Режим дня: <b>Open daily SHORT</b> — ищем шортовый свинг (домик Λ) на H1."))

    # --- 3. Свинг на H1 (как simulate в tokyo_backtest.py) ---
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
            ev.append(("blocked",
                       f"🚫 <b>Свинг {side} отсеян фильтром</b>\n{conf_t}\n"
                       f"Причина: {'; '.join(why)}.\nСегодня сделки не будет."))
            return ev

        h2, l2 = pv["h"], pv["l"]; rng = h2 - l2
        slD = rng * cfg["slPct"] / 100; tpD = rng * cfg["tpPct"] / 100
        if vConf:
            E = h2; SL = h2 - slD; TP = h2 + tpD
        else:
            E = l2; SL = l2 + slD; TP = l2 - tpD
        order = {"long": vConf, "E": E, "SL": SL, "TP": TP, "t": b["t"] + H, "risk": slD}
        info["order"] = order
        kind = "BUY LIMIT" if vConf else "SELL LIMIT"
        ev.append(("order",
                   f"📌 <b>СИГНАЛ: {kind}</b> — свинг {side}\n{conf_t}\n\n"
                   f"Вход (лимит): <b>{px(E)}</b>\n"
                   f"Стоп: <b>{px(SL)}</b>  (−{px(slD)})\n"
                   f"Тейк: <b>{px(TP)}</b>  (+{px(tpD)})\n"
                   f"Размер пивотной свечи H2−L2: {px(rng)}\n"
                   f"Ордер живёт до 23:00 МСК."))
        break

    if order is None:
        if now_ms >= t_london_end:
            info["noswing"] = True
            ev.append(("noswing", "🤷 <b>Подтверждённого свинга не было</b> в окне London — сегодня сделки нет."))
        return ev

    # --- 4. Жизнь ордера на 5m-свечах: исполнение → SL/TP → 23:00 ---
    E, SL, TP, L_ = order["E"], order["SL"], order["TP"], order["long"]
    filled = False; last_close = None
    for s in m5:
        if s["t"] < order["t"]:
            continue
        if s["t"] >= t_deadline:
            break
        last_close = s["c"]
        if not filled and ((L_ and s["l"] <= E) or (not L_ and s["h"] >= E)):
            filled = True
            info.update(filled=True, fill_t=s["t"])
            ev.append(("fill", f"✅ <b>Лимитка исполнилась</b> в {hhmm(s['t'])}–{hhmm(s['t'] + M5)} по {px(E)}.\n"
                               f"Стоп {px(SL)} · Тейк {px(TP)}"))
        if filled:
            slH = s["l"] <= SL if L_ else s["h"] >= SL
            tpH = s["h"] >= TP if L_ else s["l"] <= TP
            if slH:
                add_final(ev, info, ("result", f"🛑 <b>СТОП</b> в {hhmm(s['t'])}–{hhmm(s['t'] + M5)} по {px(SL)}. Итог: <b>−1.00R</b>"))
                return ev
            if tpH:
                r = cfg["tpPct"] / cfg["slPct"]
                add_final(ev, info, ("result", f"🎯 <b>ТЕЙК</b> в {hhmm(s['t'])}–{hhmm(s['t'] + M5)} по {px(TP)}. Итог: <b>+{r:.2f}R</b>"))
                return ev
    if now_ms >= t_deadline:
        if filled and last_close is not None:
            pnl = (last_close - E) if L_ else (E - last_close)
            r = pnl / order["risk"] if order["risk"] else 0
            add_final(ev, info, ("close23", f"⏰ <b>23:00 — позиция закрыта по рынку</b> ~{px(last_close)}.\n"
                                  f"Итог: <b>{r:+.2f}R</b> ({'+' if pnl >= 0 else '−'}{px(abs(pnl))} пунктов)"))
        else:
            add_final(ev, info, ("cancel", "⏰ <b>23:00 — лимитка не исполнилась</b>, ордер отменён. Сделки не было."))
    return ev


# ============================ «Что сейчас по индикатору?» ============================
def pct(d, base): return f"{d / base * 100:+.2f}%"


def status_text(info, now_ms, day0_ms, price):
    now = msk(now_ms); h = now.hour
    L = [f"🕒 <b>{now:%d.%m %H:%M} МСК</b>", f"💵 BTC сейчас: <b>{px(price)}</b>", ""]
    if h < 3:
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
        if now_ms >= day0_ms + CFG["deadlineHour"] * H:
            L.append("\n⏰ 23:00 прошло — лимитка не исполнилась, ордер отменён.")
        else:
            d = (price - E) if lg else (E - price)
            L.append(f"\n⏳ Ждём: исполнения лимитки. До входа {px(abs(d))} ({pct(abs(d), price)}), "
                     f"цене нужно {'опуститься' if lg else 'подняться'} до {px(E)}. Ордер живёт до 23:00.")
        return "\n".join(L)

    pnl = (price - E) if lg else (E - price)
    to_sl = (price - SL) if lg else (SL - price)
    to_tp = (TP - price) if lg else (price - TP)
    L.append(f"\n✅ <b>В позиции</b> с {hhmm(info['fill_t'])} по {px(E)}")
    L.append(f"💰 Сейчас: <b>{'+' if pnl >= 0 else '−'}{px(abs(pnl))}</b> пунктов · <b>{pnl / risk:+.2f}R</b> · {pct(pnl, E)} к цене входа")
    L.append(f"🛑 До стопа: {px(to_sl)} ({pct(to_sl, price)})")
    L.append(f"🎯 До тейка: {px(to_tp)} ({pct(to_tp, price)})")
    L.append("\n⏳ Ждём: тейк, стоп или закрытие по рынку в 23:00.")
    return "\n".join(L)


# ============================ ошибки ============================
ERR_REPEAT_MIN = 60     # повторно напоминать о той же ошибке не чаще раза в час


def report_error(st, token, chat, title, detail, now_ms):
    err = st.get("err") or {}
    if err.get("title") != title:
        err = {"title": title, "since": now_ms, "last": 0}
    if now_ms - err.get("last", 0) >= ERR_REPEAT_MIN * 60_000:
        mins = (now_ms - err["since"]) // 60_000
        text = (f"⚠️ <b>Бот Токио: сбой</b>\n<b>{title}</b>\n"
                + (f"Длится уже ~{mins} мин.\n" if mins >= 5 else "")
                + f"\n<code>{html_escape(detail)[:1500]}</code>\n\n"
                  f"Бот продолжит пробовать каждые 5 минут. Напоминание — раз в {ERR_REPEAT_MIN} мин, "
                  f"когда всё починится — пришлю «✅ работает».")
        if tg_send(token, chat, text):
            err["last"] = now_ms
    st["err"] = err


def html_escape(t): return str(t).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ============================ состояние ============================
def load_state():
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"sent": {}}


def save_state(st):
    keep = sorted(st.get("sent", {}).keys())[-14:]            # храним 2 недели
    st["sent"] = {k: st["sent"][k] for k in keep}
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


# ============================ main ============================
def run(st, token, chat, proxies, test):
    now_ms = int(time.time() * 1000)
    now = msk(now_ms)
    day0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    print(f"Запуск {now:%Y-%m-%d %H:%M} МСК · прокси в списке: {len(proxies)}")

    want_status, started = tg_requests(token, chat, st)
    if started:
        tg_send(token, chat, "👋 Бот стратегии Токио на связи.\nСигналы приходят сами (10:00–23:00 МСК), "
                             f"а кнопка «{BTN}» внизу покажет, что происходит прямо сейчас.")
    want_strategy = now.hour >= CFG["london"][0] or test
    if test and now.hour < CFG["london"][0]:
        day0 = day0 - timedelta(days=1)                            # тест утром/ночью — вчерашний день целиком
        now_ms = int(day0.timestamp() * 1000) + 24 * H - 1
        now = msk(now_ms)
        print(f"Тест до 10:00 — показываю вчерашний день {day0:%d.%m} целиком.")
    if not (want_status or want_strategy):
        print("До 10:00 МСК и кнопку не нажимали — делать нечего.")
        return
    day0_ms = int(day0.timestamp() * 1000)
    day_key = day0.strftime("%Y-%m-%d")
    sent = st.setdefault("sent", {}).setdefault(day_key, [])

    real_now = int(time.time() * 1000)
    daily = klines("1d", real_now - 400 * D1, real_now, proxies)
    t_h1, t_m5 = day0_ms + CFG["tokyo"][0] * H, day0_ms + CFG["london"][0] * H
    h1 = klines("1h", t_h1, now_ms, proxies) if now_ms > t_h1 else []
    m5 = klines("5m", t_m5, now_ms, proxies) if now_ms > t_m5 else []
    daily = [d for d in daily if d["t"] + D1 <= real_now]
    h1 = [b for b in h1 if b["t"] + H <= now_ms and b["t"] >= day0_ms]
    m5 = [s for s in m5 if s["t"] + M5 <= now_ms and s["t"] >= day0_ms]
    if not daily:
        raise ValueError("Binance вернул пустой список дневных свечей")
    if now.hour >= CFG["london"][0] and len([b for b in h1 if 3 <= msk(b["t"]).hour < 10]) < 7:
        raise ValueError(f"Binance вернул неполные данные: свечей Токио {len(h1)} из 7 после 10:00")
    htf = compute_htf(daily, CFG)

    info = {}
    events = evaluate(h1, m5, htf, now_ms, day0_ms, info=info)
    new = [(k, t) for k, t in events if k not in sent]
    print(f"Событий за день: {len(events)}, новых: {len(new)}")

    if test:
        lines = [f"🧪 <b>Тест бота Токио</b> — разбор {day0:%d.%m}",
                 f"Прокси в списке: {len(proxies)} · данные Binance получены ✅", ""]
        lines += [t for _, t in events] or ["Событий пока нет."]
        print("Тест в Telegram:", "✅" if tg_send(token, chat, "\n\n".join(lines)) else "НЕ отправлено")
        want_status = True

    if want_strategy and new and not test:
        text = f"<b>BTCUSDT.P · {now:%d.%m}</b>\n\n" + "\n\n".join(t for _, t in new)
        if not tg_send(token, chat, text):
            raise RuntimeError("Telegram не принял сообщение с сигналом — повторю в следующий запуск")
        sent.extend(k for k, _ in new)
        print("Сигналы отправлены ✅")

    if want_status:
        tick = http_json(f"https://fapi.binance.com/fapi/v1/ticker/price?symbol={SYMBOL}", proxies)
        real = int(time.time() * 1000)
        price = float(tick["price"])
        if test:
            real = now_ms
        tg_send(token, chat, status_text(info, real, day0_ms, price))
        print("Ответ на кнопку отправлен ✅")


def main():
    test = "--test" in sys.argv
    token = os.environ.get("TG_TOKEN", "").strip()
    chat = os.environ.get("TG_CHAT", "").strip()
    proxies = [p for p in (norm_proxy(x) for x in os.environ.get("PROXIES", "").splitlines()) if p]
    st = load_state()
    now_ms = int(time.time() * 1000)
    try:
        run(st, token, chat, proxies, test)
    except Exception as e:
        if isinstance(e, RuntimeError) and "прокси" in str(e):
            title = "Биржа недоступна: ни один прокси не ответил"
        elif isinstance(e, ValueError):
            title = "Биржа вернула ошибку или неполные данные"
        elif isinstance(e, RuntimeError) and "Telegram" in str(e):
            title = "Не удалось отправить сигнал в Telegram"
        else:
            title = f"Внутренняя ошибка бота ({type(e).__name__})"
        print("ОШИБКА:", title, "—", e)
        traceback.print_exc()
        if not test:
            report_error(st, token, chat, title, e, now_ms)
            save_state(st)
        sys.exit(1)
    if st.get("err") and not test:
        mins = (now_ms - st["err"]["since"]) // 60_000
        if tg_send(token, chat, f"✅ <b>Бот Токио снова работает</b>\nСбой «{st['err']['title']}» "
                                f"длился ~{mins} мин. Пропущенные события, если были, уже присланы выше."):
            st.pop("err", None)
    if not test:
        save_state(st)


if __name__ == "__main__":
    main()
