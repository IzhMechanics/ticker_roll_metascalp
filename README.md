# ticker_roll_metascalp
## смена контрактов (перенос настроек + смена стаканов)

Только stdlib: `sqlite3`, `urllib`, `tkinter`, `json`, `shutil`, `datetime`.

## Что делает
Шаги ролла (по умолчанию):
1. `settings 3.27 -> 6.27` — копирует `SettingsSet` строк OrderBookSettings с суффиксом
   `-3.27` в строки `-6.27` (UPDATE если строка есть, INSERT если нет).
2. `switch 3.27 -> 6.27` — `POST /api/change-ticker` по binding'ам, где сейчас стоит
   стакан с `-3.27` (имя binding из таблицы `BindingTypes`: linkNumber 304 → "303").
3. `settings 12.26 -> 3.27`
4. `switch 12.26 -> 3.27`

Перед реальной записью в базу автоматически делается копия
`MetaScalp_backup_YYYYmmdd_HHMMSS.db`.

## Безопасность
- dry-run по умолчанию включен
- Транспорт разрешает **только GET и POST** (PUT/DELETE → `TransportError`).
- Единственный POST — `/api/change-ticker`.
- Перед POST проверяется, что целевой тикер есть на connection
  (`GET /api/connections/{id}/tickers`, кэш) — иначе стакан не трогаем.
- `--dry-run` открывает базу read-only и POST не отправляет.

## CLI
```bash
uv run ticker_roll.py --no-gui --dry-run
uv run ticker_roll.py --no-gui                         # применить (с бэкапом)
uv run ticker_roll.py --no-gui --src 3.27 --dst 6.27 --markets 59
uv run ticker_roll.py --no-gui --steps '[{"type":"settings","src":"6.27","dst":"7.27","markets":[59]},
                                        {"type":"switch","src":"6.27","dst":"7.27","markets":[59]}]'
uv run ticker_roll.py --no-gui --bindings 303,304 --no-backup --port 17845 --exit-after 0
```
Рынки: 58 Stock, 59 Futures, 60 Currency (или `all`).

## GUI
```bash
uv run ticker_roll.py
```
- путь к базе (по умолчанию `C:\Users\-_-\AppData\Roaming\MetaScalp\MetaScalp.db`);
- Dry-run / Резервная копия / фильтр рынков;
- таблица шагов: Тип (settings|switch), Src, Dst, Рынки → «Добавить шаг» / «Удалить выбранный»;
- «Выполнить» (работает в отдельном потоке), окно лога, статусная строка.

## Известные особенности
- `linkNumber = 1` («Active window») и `None` пропускаются — их change-ticker не адресует.
- Сейчас на connection 109 нет тикеров `TTF-3.27`, `ETHA-3.27` → эти стаканы будут пропущены.
- Суффикс заменяется только в конце тикера: `FIXR-3.27 → FIXR-6.27`.
