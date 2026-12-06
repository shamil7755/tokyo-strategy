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

import json, os, sys, time, random, urllib.request, urllib.parse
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
def tg_send(token, chat, text):
    if not token or not chat:
        print("  (TG_TOKEN/TG_CHAT не заданы — сообщение не отправлено)")
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    for chunk in [text[i:i + 3900] for i in range(0, len(text), 3900)]:
        data = urllib.parse.urlencode({"chat_id": chat, "text": chunk, "parse_mode": "HTML",
                                       "disable_web_page_preview": "true"}).encode()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=20) as r:
                if r.status != 200:
                    return False
        except Exception as e:
            print("  ошибка Telegram:", getattr(e, "code", ""), e)
            return False
    return True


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
def evaluate(h1, m5, htf, now_ms, day0_ms, cfg=CFG):
    """h1/m5 — только ЗАКРЫТЫЕ свечи сегодняшнего дня. Возвращает список (ключ, текст)."""
    ev = []
    tk_s, tk_e = cfg["tokyo"]; ln_s, ln_e = cfg["london"]
    hr = lambda ms: msk(ms).hour
    t_london_end = day0_ms + ln_e * H
    t_deadline = day0_ms + cfg["deadlineHour"] * H

    # --- 1. Уровни Токио (7 часовых свечей 03:00..09:00) ---
    tok = [b for b in h1 if tk_s <= hr(b["t"]) < tk_e]
    if len(tok) < tk_e - tk_s:
        return ev
    ATH = max(b["h"] for b in tok); ATL = min(b["l"] for b in tok)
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
            ev.append(("rest", "😴 <b>Перекрытия не было</b> до 15:00 — сегодня отдыхаем, сделки нет."))
        return ev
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
            ev.append(("fill", f"✅ <b>Лимитка исполнилась</b> в {hhmm(s['t'])}–{hhmm(s['t'] + M5)} по {px(E)}.\n"
                               f"Стоп {px(SL)} · Тейк {px(TP)}"))
        if filled:
            slH = s["l"] <= SL if L_ else s["h"] >= SL
            tpH = s["h"] >= TP if L_ else s["l"] <= TP
            if slH:
                ev.append(("result", f"🛑 <b>СТОП</b> в {hhmm(s['t'])}–{hhmm(s['t'] + M5)} по {px(SL)}. Итог: <b>−1.00R</b>"))
                return ev
            if tpH:
                r = cfg["tpPct"] / cfg["slPct"]
                ev.append(("result", f"🎯 <b>ТЕЙК</b> в {hhmm(s['t'])}–{hhmm(s['t'] + M5)} по {px(TP)}. Итог: <b>+{r:.2f}R</b>"))
                return ev
    if now_ms >= t_deadline:
        if filled and last_close is not None:
            pnl = (last_close - E) if L_ else (E - last_close)
            r = pnl / order["risk"] if order["risk"] else 0
            ev.append(("close23", f"⏰ <b>23:00 — позиция закрыта по рынку</b> ~{px(last_close)}.\n"
                                  f"Итог: <b>{r:+.2f}R</b> ({'+' if pnl >= 0 else '−'}{px(abs(pnl))} пунктов)"))
        else:
            ev.append(("cancel", "⏰ <b>23:00 — лимитка не исполнилась</b>, ордер отменён. Сделки не было."))
    return ev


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
def main():
    test = "--test" in sys.argv
    token = os.environ.get("TG_TOKEN", "").strip()
    chat = os.environ.get("TG_CHAT", "").strip()
    proxies = [p for p in (norm_proxy(x) for x in os.environ.get("PROXIES", "").splitlines()) if p]

    now_ms = int(time.time() * 1000)
    now = msk(now_ms)
    day0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    print(f"Запуск {now:%Y-%m-%d %H:%M} МСК · прокси в списке: {len(proxies)}")

    if now.hour < CFG["london"][0]:
        if not test:
            print("До 10:00 МСК — окно Токио ещё не закрыто, делать нечего.")
            return
        # тест ночью/утром: разбираем ВЧЕРАШНИЙ полный день
        day0 = day0 - timedelta(days=1)
        now_ms = int(day0.timestamp() * 1000) + 24 * H - 1
        now = msk(now_ms)
        print(f"Тест до 10:00 — показываю вчерашний день {day0:%d.%m} целиком.")
    day0_ms = int(day0.timestamp() * 1000)
    day_key = day0.strftime("%Y-%m-%d")

    st = load_state()
    sent = st.setdefault("sent", {}).setdefault(day_key, [])

    try:
        daily = klines("1d", now_ms - 400 * D1, now_ms, proxies)
        h1 = klines("1h", day0_ms + CFG["tokyo"][0] * H, now_ms, proxies)
        m5 = klines("5m", day0_ms + CFG["london"][0] * H, now_ms, proxies)
    except RuntimeError as e:
        print("ОШИБКА:", e)
        if "proxyfail" not in sent and not test:
            if tg_send(token, chat, "⚠️ <b>Бот Токио: ни один прокси не ответил</b>\n"
                                    "Данные Binance не получены. Бот продолжит пробовать каждые 5 минут.\n"
                                    f"<code>{e}</code>"):
                sent.append("proxyfail"); save_state(st)
        sys.exit(1)
    except ValueError as e:
        print("ОШИБКА ЗАПРОСА:", e)
        sys.exit(1)

    daily = [d for d in daily if d["t"] + D1 <= now_ms]           # только закрытые
    h1 = [b for b in h1 if b["t"] + H <= now_ms and b["t"] >= day0_ms]
    m5 = [s for s in m5 if s["t"] + M5 <= now_ms and s["t"] >= day0_ms]
    htf = compute_htf(daily, CFG)

    events = evaluate(h1, m5, htf, now_ms, day0_ms)
    new = [(k, t) for k, t in events if k not in sent]

    print(f"Событий за день: {len(events)}, новых: {len(new)}")
    for k, t in events:
        print(f"  [{'НОВОЕ' if (k, t) in new else 'было'}] {k}")

    if test:
        lines = [f"🧪 <b>Тест бота Токио</b> — {now:%d.%m %H:%M} МСК",
                 f"Прокси в списке: {len(proxies)} · данные Binance получены ✅",
                 f"Свечей: D1 {len(daily)}, H1 {len(h1)}, 5m {len(m5)}", ""]
        lines += [t for _, t in events] or ["Событий пока нет."]
        ok = tg_send(token, chat, "\n\n".join(lines))
        print("Тестовое сообщение в Telegram:", "отправлено ✅" if ok else "НЕ отправлено")
        return

    if not new:
        print("Новых событий нет.")
        return

    header = f"<b>BTCUSDT.P · {now:%d.%m}</b>"
    text = header + "\n\n" + "\n\n".join(t for _, t in new)
    if tg_send(token, chat, text):
        sent.extend(k for k, _ in new)
        if "proxyfail" in sent:
            sent.remove("proxyfail")                 # связь восстановилась — снова можно предупредить
        save_state(st)
        print("Отправлено в Telegram ✅")
    else:
        print("Telegram не принял сообщение — повторим в следующий запуск.")
        sys.exit(1)


if __name__ == "__main__":
    main()
