# tokyo-strategy

Сигнальный бот стратегии «Токио» (BTCUSDT.P, Binance Futures) → Telegram.

- `bot.py` — считает день: уровни Токио → перекрытие → свинг H1 → HTF-фильтры D1 → лимитка → исход.
- `.github/workflows/bot.yml` — запуск каждые 5 минут, 10:00–23:55 МСК.
- `state.json` — какие события уже отправлены (создаётся ботом).

Секреты (Settings → Secrets and variables → Actions): `TG_TOKEN`, `TG_CHAT`, `PROXIES`.
