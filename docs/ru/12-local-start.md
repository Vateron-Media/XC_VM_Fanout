# 12. Локальный запуск и диагностика

Требования: Linux, Go по [`go.mod`](../../go.mod), Python ≥ 3.10, curl, FFmpeg и FFprobe с `libx264`, `aac`, `drawtext`. Нужны разрешения на loopback TCP и Unix-сокеты. Здесь описаны ручной запуск и диагностика; автоматические прогоны — в [главе 13](13-testing.md).

## Быстрый старт одиночного демона

Выполните из корня репозитория в bash. `mktemp` выбирает отдельный короткий каталог; завершение shell очищает только его процессы, а артефакты остаются.

```bash
GOWORK=off go build -o /tmp/xc_fanout-local ./cmd/xc_fanout
RUN_DIR=$(mktemp -d /tmp/fo.XXXXXX)
DAEMON_PID=
cleanup() {
  if [ -n "$DAEMON_PID" ]; then kill -TERM "$DAEMON_PID" 2>/dev/null; wait "$DAEMON_PID" 2>/dev/null; fi
  python3 test/bench.py sources stop --out "$RUN_DIR/origin"
}
trap cleanup EXIT
python3 test/bench.py sources start --out "$RUN_DIR/origin"
python3 test/bench.py sources catalog --out "$RUN_DIR/origin"
printf '%s\n' '{"hls_target_sec":2,"hls_window":4,"grace_sec":10,"source_backend":"auto"}' > "$RUN_DIR/config.json"
/tmp/xc_fanout-local -sock "$RUN_DIR/http.sock" -ctl "$RUN_DIR/ctl.sock" \
  -ingestdir "$RUN_DIR/ingest" -config "$RUN_DIR/config.json" > "$RUN_DIR/daemon.log" 2>&1 &
DAEMON_PID=$!
for attempt in {1..50}; do
  curl -fsS --unix-socket "$RUN_DIR/http.sock" http://localhost/healthz && break
  sleep .2
done
ORIGIN_PORT=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$RUN_DIR/origin/address.json")
curl -fsS --unix-socket "$RUN_DIR/ctl.sock" -X PUT http://localhost/streams/control \
  -H 'Content-Type: application/json' --data "{\"urls\":[\"http://127.0.0.1:$ORIGIN_PORT/ts/control\"]}"
curl -fsS --unix-socket "$RUN_DIR/ctl.sock" 'http://localhost/probe/control?wait=5000'
# curl's exit 28 here means the deliberately bounded live capture ended.
curl -sS --max-time 8 --unix-socket "$RUN_DIR/http.sock" \
  'http://localhost/live/control?prebuffer=0' -o "$RUN_DIR/client.ts"
ffmpeg -v error -i "$RUN_DIR/client.ts" -map 0:v:0 -vf fps=2 -f framemd5 "$RUN_DIR/frames.md5"
cat "$RUN_DIR/frames.md5"
```

Признаки успеха: `/healthz` отвечает `ok`, регистрация — HTTP 204, `/probe` возвращает `has_data:true`, FFmpeg декодирует кадры и их хеши меняются. Последнее — выборочная проверка содержимого; `has_data` считает свежие байты и не распознаёт застывшее изображение. Автоматические критерии описаны в [главе 13](13-testing.md#критерии-и-границы-измерений). HLS может сначала возвращать 404, пока не закрылись первые сегменты; опрашивайте `/hls/control/index.m3u8` и проверяйте продвижение последовательности.

```bash
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream control --mode freeze
python3 test/bench.py sources status --out "$RUN_DIR/origin"
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream control --mode normal
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream hls_ts --mode playlist_freeze
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream hls_ts --mode normal
# Штатное завершение сейчас; артефакты находятся в RUN_DIR.
exit
```

## Агент и граница автономного кластера

Сборка: `GOWORK=off go build -o /tmp/xc_agent-local ./cmd/xc_agent`. Настоящий LB запускается как `/tmp/xc_agent-local run -role lb -state /path/to/installed/agent.json -fanout-ctl /path/to/control.sock`. Каталог состояния должен быть отдельным для каждого узла. `agent.json` содержит идентичность, ключи и адреса MAIN, подготовленные штатными `keygen`/`install`/`enrol`; файл нельзя заменить пустым JSON. Команды установки и включение flows описаны кодом XC_VM `LbInstallFlow` и требуют тестового MAIN.

В этом репозитории нет самостоятельного production-сервера MAIN для enrolment и выдачи подписанной реплики. `run -role main` — data-plane relay, а не замена API панели. Поэтому `--topology cluster` в локальном раннере сохраняет `BLOCKED` для регистрации, не выдаёт успешный кластерный результат. Для существующих проверок совместимости на подготовленном ПК:

```bash
XCVM_PANEL_DIR=/path/to/XC_VM GOWORK=off go run ./internal/tests test -count=1 ./internal/agent/runtime/
```

Нужны зависимости interop-тестов из XC_VM, включая БД/Redis там, где их используют тесты; это ещё не проверка свежего видео через два LB. Порядок ролей и схема связей: [10](10-cluster-roles.md), [11](11-diagrams.md).

## Пошаговая диагностика

| Симптом | Последовательность проверки | Ограничение вывода |
|---|---|---|
| Демон не стартует | Проверить `daemon.log`, права каталога и сокета, конфликт существующего listener; затем `/healthz` | Наличие файла сокета не доказывает работающий процесс |
| Источник оборвался | `GET /streams/id`: `running`, `has_data`, `since_data_ms`; журнал категории `puller`; проверить origin непосредственно | `running` может оставаться true во время reconnect |
| HTTP отвечает, видео застыло | Снять новый клиентский TS/HLS, декодировать framemd5, сравнить последние кадры; сверить ID и время источника | Счётчик байтов не доказывает свежую картинку; хеши не измеряют абсолютную задержку |
| HLS не движется | Сравнить media sequence и имена сегментов в двух плейлистах; получить сегменты и декодировать | Один HTTP 200 и один старый сегмент не подтверждают выдачу |
| Агент завис/MAIN недоступен | Проверить лог агента, `GET /v1/status` через его `agent.sock`, lease и возраст реплики, signed health MAIN | MAIN relay 503 без identity не является готовностью |
| Узлы перестали обмениваться | Сверить flows, назначенные записи `replica/streams`, tickets и generation; отдельно проверить прямой клиентский маршрут | Перенос существующего TCP-зрителя между LB не обещан |
| Растёт RSS/FD | `GET /memory`, `/connections?detail=1`, `/monitors/state`, `/proc/PID/status` и `/proc/PID/fd`; сравнить после разогрева и снятия нагрузки | Go soft limit не является жёстким ограничением RSS; сравнивайте одинаковую нагрузку |

Управляющие запросы выполняйте через `curl --unix-socket /path/to/control.sock http://localhost/...`. Включить выборочный лог можно JSON-полем `debug_cats` (например, `puller,viewer,reaper`); ожидайте следующего опроса config. CLI/переменная окружения debug имеют приоритет. Не публикуйте control socket наружу: он позволяет удалять потоки и передавать команды супервизору.

## Автоматические проверки

Команды профилей, каталог потоков, точечные сценарии, пороги и формат отчёта
собраны в [13. Локальный испытательный стенд](13-testing.md).
