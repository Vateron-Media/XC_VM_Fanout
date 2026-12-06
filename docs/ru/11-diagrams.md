# 11. Схемы fanout и взаимодействия с XC_VM

Схемы относятся к `XC_VM_Fanout` commit `7d923493e6fc4085b8b9d0b3913275ce7d276541` и соседнему `XC_VM` commit `fa07065ebcdd83d8532bf95e4f26f13d682dac84`. Подписи стрелок обозначают вызов, состояние или медиаданные; толщина линий не показывает объём трафика. Это схема кода, не результат живого кластерного прогона.

## 1. Что находится в бинарниках

![Бинарники, процессы и пакеты](../assets/architecture/ru/01-components.png)

`xc_node` упаковывает две роли, но не запускает третью независимую кластерную службу. Агент и демон могут работать отдельными процессами и общаются через локальные сокеты; прямого импорта одного runtime другим нет. Основание: [`cmd/xc_node/main.go`](../../cmd/xc_node/main.go), [`internal/README.md`](../../internal/README.md), [`agentcmd.go`](../../internal/agent/app/agentcmd.go).

## 2. Где живёт поток и куда идут байты

![Медиаданные внутри демона](../assets/architecture/ru/02-media-path.png)

Один `Stream` владеет своим `Hub` и состоянием жизненного цикла. `Publish` обновляет время последних данных и передаёт TS в `Hub`; `Hub` хранит один кольцевой буфер, из которого live-зритель читает курсором, а HLS собирает сегменты. Медленный зритель, чей курсор вышел за хвост кольца, отключается; отдельной безграничной очереди на каждого зрителя нет. `GET /healthz` подтверждает ответ процесса, но не свежий декодируемый кадр. Основание: [`Stream`](../../internal/fanout/server/server.go), [`Hub`](../../internal/fanout/hub/hub.go), [`puller`](../../internal/fanout/puller/puller.go), [`ts/join`](../../internal/media/ts/join/tsjoin.go).

Транспорт источника имеет значение: RTMP/SRT/RTSP URL в puller демона не проходят его HTTP probe до FFmpeg. Внешний энкодер XC_VM может сам получить такой источник и подать готовый TS через ingest; это другой путь.

### Вход HLS с fMP4/CMAF

![Приём fMP4 и ремукс в MPEG-TS](../assets/architecture/ru/10-fmp4-source.png)

[Открыть SVG для увеличения](../assets/architecture/ru/10-fmp4-source.svg).
Нативный HLS-получатель читает init-сегмент из `EXT-X-MAP`, разбирает треки и
фрагменты `moof`/`mdat`, переводит H.264 в Annex-B и добавляет ADTS к AAC. Сэмплы
упорядочиваются по DTS и передаются в TS-мультиплексор с PTS/DTS на шкале 90 кГц.
Перекодирования на этом пути нет: в кольце и на штатных потоковых выходах находятся
уже пакеты MPEG-TS. Это поддерживаемое подмножество HLS/fMP4, не универсальный MP4-плеер.

Основание: [`ParseInit`](../../internal/media/fmp4/init.go),
[`ParseFragment`](../../internal/media/fmp4/fragment.go),
[`AnnexB / ADTS`](../../internal/media/fmp4/tsform.go),
[`hlsPuller.remuxFragment`](../../internal/media/source/hls.go),
[`ts/mux`](../../internal/media/ts/mux/),
[`serveLive / serveHLS`](../../internal/fanout/server/server.go).
В режиме `auto` неподдерживаемый вариант передаётся FFmpeg; при `native` следует отказ.
Отдельная fMP4-аудиодорожка — одна из границ нативного пути. Схема сверена с кодом;
это не график измеренной скорости или задержки. Команда клиентской проверки на ПК:

```bash
make scenario SCENARIO=hls_fmp4_input DURATION=60 OUT=/tmp/fo-fmp4-diagram-check
```

### Кольцо GOP и курсоры зрителей

![Общее кольцо GOP и независимые курсоры](../assets/architecture/ru/03-ring.png)

`Hub.Join` возвращает PAT/PMT и курсор начала. `Follow` закрепляет части кольца на время записи; `writeRun` работает вне `Hub.mu`, после него вызывается `Release`. Курсор перед старейшим сохранённым GOP получает `behind=true`, и отключается только этот зритель. HLS читает те же GOP через индекс; кэш готовых сегментов не является вторым TS-кольцом. См. [`hub.go`](../../internal/fanout/hub/hub.go), [`tsjoin.go`](../../internal/media/ts/join/tsjoin.go).

## 3. Классический XC_VM: авторизация и выдача TS

![Авторизация и live TS через XC_VM](../assets/architecture/ru/04-xcvm-ts.png)

Это путь при включённом fanout и допуске лицензии. Для не-proxy live-потока XC_VM регистрирует `/ingest/<id>` и его продюсер пишет в возвращённый Unix-сокет; в последовательности выше блок `register/probe` относится именно к proxy-потоку. `live.php` записывает daemon TS-соединение с `pid=0`, а `fanout_sync` сверяет UUID по `/connections` и скорости по `/rates`. При выключенном `fanout_enabled` или недопуске лицензии панель выбирает legacy-путь; падение демона при включённом режиме само по себе не переключает зрителя на legacy. Основание в XC_VM: `src/Public/stream/live.php:115–149, 427–500`, `src/Streaming/Fanout/FanoutMode.php:35–60`, `src/Cli/Commands/FanoutSyncCommand.php:122–151`; в fanout: [`server.go`](../../internal/fanout/server/server.go).

### HLS в классическом режиме

![Пути плейлиста и сегментов HLS](../assets/architecture/ru/05-xcvm-hls.png)

Плейлист проходит через PHP, но байты сегмента идут через nginx к демону. Для VOD/timeshift есть отдельная передача через манифест и `/file/<id>`; это не HLS-кольцо. Основание в XC_VM: `src/Public/stream/live.php:390–412`, `src/Public/stream/segment.php:120–149`, `src/bin/nginx/conf/nginx.conf:200–251`; в fanout: [`serveHLS`](../../internal/fanout/server/server.go), [`files.go`](../../internal/fanout/server/files.go).

## 4. Кто управляет настройками, энкодером и ресурсами

![Настройки и наблюдение за энкодером](../assets/architecture/ru/06-supervision.png)

PHP составляет команду энкодера и остаётся владельцем записей БД; при включённой супервизии демон исполняет и перезапускает переданную команду. `config.json` опрашивается демоном по `mtime`, поэтому изменение панели не обязано примениться в момент записи. Встроенное `supervise=false` отличается от значения, которое установленная панель записывает из `fanout_supervise` (в панели по умолчанию включено). Основание в XC_VM: `src/Streaming/Fanout/FanoutConfig.php:96–146`, `src/Domain/Stream/StreamProcess.php:1769–1773, 2145–2213`, `src/Cli/Commands/FanoutSyncCommand.php:122–151`; в fanout: [`config.go`](../../internal/fanout/config/config.go), [`monitor.go`](../../internal/fanout/server/monitor.go).

## 5. Serve-only LB и MAIN: состояние отдельно от медиаданных

![Serve-only LB и MAIN](../assets/architecture/ru/07-cluster.png)

Схема предполагает зарегистрированный LB, включённые нужные flows и `SeedFanout`. На serve-only LB нет PHP, который перерегистрирует поток при каждом запросе. Агент берёт назначенные записи из подписанной реплики и поддерживает регистрации демона через control socket. После смены boot ID демона агент повторно регистрирует удерживаемые потоки; периодическая сверка удаляет лишние регистрации. `front` обслуживает известные публичные маршруты через gateway; при настроенном nginx backend часть запросов может быть передана туда, а без backend переходный запрос может получить 502. Схема не обещает автоматический перенос уже открытого зрительского соединения между LB. Основание: [`streams.go`](../../internal/agent/runtime/streams.go), [`streamregister.go`](../../internal/agent/runtime/streamregister.go), [`fanout.go`](../../internal/agent/runtime/fanout.go), [`front/server.go`](../../internal/fanout/front/server.go), [`gateway`](../../internal/fanout/gateway/), [`mainrole.go`](../../internal/agent/runtime/mainrole.go). На стороне XC_VM: `src/Core/Cluster/ReplicaStreams.php`, `src/Cli/Commands/LbInstallFlow.php`, `src/Cli/Commands/ClusterMainDataplaneCommand.php`.

`xc_agent run -role main` на MAIN имеет отдельное назначение: relay для собственного data plane MAIN. Он не выполняет LB-циклы hello, heartbeat и репликации; без `main_agent.json` отвечает 503 и не является признаком готовности кластера.

## 6. Время жизни pull-потока

![Жизненный цикл pull-потока](../assets/architecture/ru/08-lifecycle.png)

TS-зритель удерживает `refs`; HLS-запрос обновляет `lastAccess`, но постоянной ссылки не держит. Reaper останавливает control-managed puller после `grace_sec` без зрителей и обращений, затем очищает кольцо. При возврате источник может снова давать байты до появления декодируемого кадра: это разные моменты. Источники ingest и супервизируемые энкодеры имеют другие правила остановки, описанные в [жизненном цикле](05-lifecycle.md) и [runbook супервизора](../en/09-encoder-supervision.md). Основание: [`server.go`](../../internal/fanout/server/server.go), [`puller.go`](../../internal/fanout/puller/puller.go).

## 7. Отказ источника и возвращение медиаданных

![Разные моменты восстановления](../assets/architecture/ru/09-recovery.png)

Обнаружение отказа, изменение состояния, первые новые байты и первый свежий декодированный кадр — отдельные моменты. Ответ HTTP 200 и открытый TCP не доказывают движение видео. Схема не утверждает кластерное переключение. См. [`puller.go`](../../internal/fanout/puller/puller.go), [`source.go`](../../internal/media/source/source.go), [`server.go`](../../internal/fanout/server/server.go).

## Как читать эти схемы

| Участок | Штатный интерфейс | Что означает «работает» |
|---|---|---|
| Процесс демона | `GET /healthz` на client socket | Демон отвечает; свежесть видео не доказана |
| Поток | `GET /streams/<id>` на control socket | Регистрация и последние данные видны; декодирование не доказано |
| Зритель | `GET /live/<id>` или HLS playlist+segment | Клиент получил новые декодируемые кадры |
| LB-агент | `GET /v1/status` на `agent.sock`, подписанные ответы MAIN | Состояние/lease/реплика согласованы; медиавывод надо проверить отдельно |
| MAIN relay | `xc_agent run -role main` и его состояние | 503 без identity не означает готовность |

Порядок запуска и проверки медиаданных описан в [главе 13](13-testing.md).


Схемы встроены как PNG и открываются в обычном Markdown-просмотрщике. Для увеличения доступны [SVG](../assets/architecture/ru/); редактируемые [DOT-исходники и инструкция](../diagrams/README.md). Пересобрать: `make diagrams` (Python 3 + Graphviz).
