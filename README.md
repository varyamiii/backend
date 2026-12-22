# Сервис предсказания нарушений в объявлениях

Сервис отдаёт одно булево значение: `true` означает, что в объявлении ожидаются нарушения, `false` означает, что нарушений не ожидается. Правило наивное: подтверждённый продавец публикует объявления без нарушений, неподтверждённый продавец публикует объявления без нарушений при наличии изображений.

## Предсказание по полному запросу

`POST /predict` принимает данные объявления целиком и работает на данных о продавцах в памяти процесса.

| Поле | Тип | Ограничения |
| --- | --- | --- |
| `seller_id` | int | больше 0 |
| `is_verified_seller` | bool | обязательное |
| `item_id` | int | больше 0 |
| `name` | str | от 1 до 200 символов |
| `description` | str | от 1 до 5000 символов |
| `category` | int | больше 0 |
| `images_qty` | int | не меньше 0 |

Все поля обязательные, лишние поля запрещены.

```bash
curl -X POST http://127.0.0.1:8000/predict \
  -H "Content-Type: application/json" \
  -d '{"seller_id": 42, "is_verified_seller": false, "item_id": 1001,
       "name": "Велосипед Merida", "description": "Горный велосипед",
       "category": 7, "images_qty": 3}'
```

Ответ: `false`.

## Предсказание по идентификатору

`GET /simple_predict?item_id=1` берёт объявление и продавца из PostgreSQL одним запросом и применяет то же правило. Формат ответа совпадает с `/predict`.

```bash
curl "http://127.0.0.1:8000/simple_predict?item_id=1"
```

Перед походом в базу сервис смотрит в кэш Redis, при промахе читает базу и записывает результат в кэш. Оценка объявления имитирует работу модели случайной паузой от 100 мс до 6 с, поэтому повторный запрос виден наглядно: первый занимает секунды, второй отдаётся из кэша за миллисекунды.

## Настройки сервиса

Переменные окружения перечислены в `.env.example`, значения по умолчанию сохраняют поведение из ДЗ5. Все чтения идут через геттеры `app/settings.py`: каждый геттер читает окружение при вызове, поэтому изменение переменной действует без переимпорта модулей, а тесты подменяют окружение через `monkeypatch`.

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `LOG_LEVEL` | `INFO` | уровень логирования консоли: `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `PROCESS_NAME` | `app` | имя процесса, задаёт файл лога `logs/<PROCESS_NAME>.log` |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5435/hw` | строка подключения к PostgreSQL |
| `DB_POOL_MIN_SIZE` | `1` | минимальный размер пула PostgreSQL |
| `DB_POOL_MAX_SIZE` | `10` | максимальный размер пула PostgreSQL |
| `DB_POOL_TIMEOUT_S` | `1.0` | предел ожидания свободного соединения из пула PostgreSQL, секунды |
| `REDIS_URL` | `redis://localhost:6379/0` | строка подключения к Redis |
| `REDIS_CONNECT_TIMEOUT_S` | `0.2` | таймаут подключения к Redis, секунды |
| `REDIS_SOCKET_TIMEOUT_S` | `0.2` | таймаут операций сокета Redis, секунды |
| `AUDIT_LOG_PATH` | `logs/predictions.jsonl` | путь журнала аудита решений |
| `MONITOR_LOG_PATH` | `logs/moderation_monitor.log` | путь журнала монитора очереди |
| `MONITOR_ALERT_AGE_SECONDS` | `600` | возраст самой старой задачи или строки outbox для флага `alert`, секунды |
| `MONITOR_LOCK_KEY` | `5570757340934656513` | 64-битный ключ сессионной advisory-блокировки монитора |
| `MODEL_DELAY_MIN_S` | `0.1` | нижняя граница случайной паузы модели, секунды |
| `MODEL_DELAY_MAX_S` | `6` | верхняя граница случайной паузы модели, секунды |
| `MODEL_FAILURE_RATE` | `0` | доля вызовов, падающих с `ModelError` |
| `MODEL_TIMEOUT_S` | `3` | предел ожидания модели в `/predict`, `/simple_predict` и воркере |
| `MODEL_MAX_CONCURRENCY` | `10` | число одновременных вызовов модели в синхронных ручках (bulkhead) |
| `MODEL_QUEUE_TIMEOUT_S` | `0.5` | ожидание свободного слота модели до ответа 503 с Retry-After |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | адрес брокера Kafka |
| `KAFKA_GROUP_ID` | `moderation-worker` | идентификатор группы потребителя Kafka |
| `KAFKA_REQUESTS_TOPIC` | `moderation.requests` | топик запросов модерации |
| `KAFKA_DLQ_TOPIC` | `moderation.requests.dlq` | топик недоставленных сообщений |
| `WORKER_METRICS_PORT` | `8001` | порт метрик воркера |
| `RELAY_METRICS_PORT` | `8002` | порт метрик relay |
| `OUTBOX_RETENTION_DAYS` | `7` | срок хранения опубликованных строк outbox, дни |
| `PROCESSED_EVENTS_RETENTION_DAYS` | `7` | срок хранения отметок `processed_events`, дни |

Таймауты Redis настраиваются переменными `REDIS_CONNECT_TIMEOUT_S` и `REDIS_SOCKET_TIMEOUT_S`, по умолчанию 0.2 секунды: при недоступном Redis запрос переходит на PostgreSQL, а не ждёт сеть.

## Асинхронная модерация

`POST /async_predict` принимает тело `{"item_id": 1}`, создаёт задачу и событие outbox в одной транзакции и сразу отвечает `{"task_id": 1, "status": "pending"}`. В Kafka обработчик не ходит и предсказания не ждёт.

`GET /moderation_result/1` отдаёт `{"task_id": 1, "status": "completed", "is_violation": true, "error_message": null}`. Статусы: `pending`, `completed`, `failed`.

Путь события: задача и строка outbox пишутся в PostgreSQL, relay читает неотправленные строки через `FOR UPDATE SKIP LOCKED` и публикует их в `moderation.requests`, воркер читает топик, делает предсказание и сохраняет результат. Offset коммитится только после обработки, поэтому доставка работает по схеме at-least-once. Дубли отсекаются таблицей `processed_events`: повторное событие не запускает предсказание. Временные ошибки и таймаут модели повторяются до трёх раз с экспоненциальной задержкой и случайной добавкой, постоянные ошибки и исчерпанные повторы уводят сообщение в `moderation.requests.dlq`, а задача получает статус `failed`.

## Таймауты и деградация зависимостей

Вызов модели в `/predict`, `/simple_predict` и воркере ограничен `MODEL_TIMEOUT_S`. В синхронных ручках таймаут даёт `503` с подсказкой получить результат через `/async_predict`, метрика `model_predictions_total{result="timeout"}` растёт. В воркере таймаут превращается в `TemporaryModerationError` и повторяется по правилам ДЗ4.

Redis является ускорением: ошибка чтения или записи кэша пишется в лог, увеличивает `cache_requests_total{result="error"}` и пропускает запрос в PostgreSQL. Остановка Redis не роняет `/simple_predict`, после возврата Redis кэш снова работает без перезапуска сервиса.

Ожидание свободного соединения ограничено `pool.acquire(timeout=DB_POOL_TIMEOUT_S)`, при исчерпании пула клиент получает `503` за секунду. Соединение занято только на время SQL, не на паузу модели. По закону Литтла число занятых соединений равно интенсивности запросов, умноженной на время удержания: при 10 соединениях и удержании на 6 секунд паузы сервис пропустил бы только около 1.67 запроса в секунду, а короткое удержание оставляет пул свободным на время сна.

## Health checks

`GET /health/live` всегда отвечает `200` без обращения к зависимостям. `GET /health/ready` проверяет PostgreSQL запросом `SELECT 1` с таймаутом: при недоступной базе отдаёт `503`; при недоступном Redis отдаёт `200` с полем `"status": "degraded"` и именем недоступной зависимости. Health-ручки исключены из метрик `http_*`, чтобы не искажать SLI.

## Наблюдаемость

`docker compose up -d --wait` поднимает Prometheus, Grafana, Redpanda и Redis рядом с PostgreSQL. На почту метрик сервис отдаёт `GET /metrics`, воркер слушает `:8001`, relay `:8002`. Prometheus опрашивает три job с интервалом 5 секунд. Grafana через provisioning подхватывает datasource и дашборд `observability/grafana/provisioning/dashboards/json/moderation.json`, настройки лежат в `observability/grafana/provisioning`. Prometheus доступен на `http://localhost:9090`, Grafana на `http://localhost:3000`, дашборд `http://localhost:3000/d/moderation/moderation`.

API пишет RED-метрики `http_requests_total{method,path,status}`, `http_request_duration_seconds{method,path}`, `http_in_flight_requests`. В `path` записан шаблон маршрута (`/moderation_result/{task_id}`), неизвестные пути получают `unmatched`. Гистограмма задержек имеет бакеты от 5 мс до 15 с: быстрые попадания в кэш попадают в нижние бакеты, медианные промахи с паузой модели в средние, таймаут и тяжёлый перегруз в верхние. Бизнес-метрики: `model_predictions_total{result}`, `model_prediction_duration_seconds`, `cache_requests_total{result}`, `model_in_flight`, `model_rejected_total`. Воркер отдаёт `moderation_messages_total{status}`, `moderation_retries_total`, `moderation_dlq_total`, `moderation_task_e2e_seconds`. Relay отдаёт `outbox_unpublished` и `outbox_oldest_unpublished_age_seconds`. Идентификаторов объявлений, задач, продавцов и `trace_id` в лейблах нет.

## SLO и алерт

Оба SLO для `/simple_predict` описаны в `SLO.md`: доступность 99.5% за 30 суток и задержка 95% ответов быстрее 1 секунды за 30 суток, там же приведены PromQL, выбор целей и error budget. Правила лежат в `observability/prometheus/alerts.yml`, алерт `SimplePredictErrorBudgetBurn` срабатывает при burn rate 14.4 одновременно на окнах 1 час и 5 минут.

Проверка на нагрузке с `MODEL_FAILURE_RATE=0.2`: доля ответов `503` на `/simple_predict` держалась около 18%, ratio burn rate превысил 14.4 на обоих окнах, алерт перешёл в `firing`. Скриншот: `docs/alert_firing.png`.

![Алерт SimplePredictErrorBudgetBurn в состоянии firing](docs/alert_firing.png)

## Нагрузочное тестирование

Сценарий `load/k6.js` использует открытую модель `constant-arrival-rate`, темп и длительность задаются флагами `RATE` и `DURATION`. База наполняется набором из 20 продавцов и 1000 объявлений скриптом `scripts/seed.py`, запросы идут по случайному `item_id` от 1 до 1000. Нагрузка запускается с задержкой модели `MODEL_DELAY_MIN_S=0.05` и `MODEL_DELAY_MAX_S=0.3`, чтобы мерить сервис, а не `asyncio.sleep`.

```bash
python scripts/seed.py
docker compose --profile load run --rm -e RATE=20 -e DURATION=30s k6 run /scripts/k6.js
```

| RATE, запросов/с | Фактический RPS | p50 | p95 | p99 | Доля ошибок | Доля попаданий в кэш |
| --- | --- | --- | --- | --- | --- | --- |
| 20 | 20.04 | 2.38 мс | 3.81 мс | 4.19 мс | 0% | 100% |
| 200 | 200.02 | 1.64 мс | 2.39 мс | 8.80 мс | 0% | 100% |
| 500 | 499.96 | 1.07 мс | 2.47 мс | 20.21 мс | 0% | 100% |
| 600 | 599.94 | 1.02 мс | 4.76 мс | 48.65 мс | 0% | 100% |
| 700 | 699.86 | 1.41 мс | 95.10 мс | 124.78 мс | 0% | 100% |
| 800 | 758.66 | 606.35 мс | 1.09 с | 1.10 с | 0% | 100% |
| 900 | 740.02 | 1.73 с | 6.00 с | 6.23 с | 0% | 100% |
| 1000 | 666.31 | 2.83 с | 13.87 с | 14.40 с | 0% | 100% |

До 700 запросов в секунду сервис укладывается в оба SLO. На 800 запросах в секунду p95 вырастает до 1.09 с, порог задержки SLO 1 с нарушен, при этом `5xx` нет. Насыщается CPU процесса API: процесс тратит около 0.92 ядра на 700 запросах и 1.13 ядра на 800, пул соединений и модель не заняты, потому что все ответы взяты из кэша, промахов и обращений к модели ноль. На 900 и 1000 запросах фактический RPS падает из-за очереди и конкуренции за CPU с генератором k6, p95 растёт до 6 и 13.87 секунды, на 1000 теряется 962 итерации из-за исчерпания VUs. Предел сервиса около 700 запросов в секунду на одном процессе uvicorn.

Сравнение холодного и тёплого прогонов при `RATE=20` и задержке модели 50 до 300 мс:

| Прогон | RPS | p50 | p95 | p99 | Ошибки | Попадания в кэш |
| --- | --- | --- | --- | --- | --- | --- |
| Холодный, Redis пустой | 19.97 | 149.57 мс | 290.35 мс | 301.67 мс | 0% | 17.71% |
| Тёплый, все 1000 объявлений в кэше | 20.04 | 2.38 мс | 3.81 мс | 4.19 мс | 0% | 100% |

Тёплый кэш сокращает p95 с 290 мс до 3.8 мс и p99 с 301 мс до 4.2 мс. Доля попаданий в холодном прогоне 17.71% получается из повторных обращений к случайно выбранным объявлениям внутри того же прогона.

Скриншот дашборда во время тяжёлого прогона `RATE=800`: `docs/dashboard_load.png`.

![Дашборд Grafana во время тяжёлого прогона](docs/dashboard_load.png)

Демонстрация сервиса на видео: `docs/screencast.mp4`. Файл показывает синхронный прогноз и кэш Redis, дашборд Grafana, асинхронную модерацию через outbox и Kafka и один `trace_id` в логах API, relay и worker.

## Бонус: bulkhead и load shedding

Синхронные ручки `/predict` и `/simple_predict` проходят вызов модели через `asyncio.Semaphore` на `MODEL_MAX_CONCURRENCY` слотов. Если слот не освободился за `MODEL_QUEUE_TIMEOUT_S`, запрос сразу получает `503` с заголовком `Retry-After: 1`, метрика `model_rejected_total` растёт, в лог пишется WARNING `Очередь к модели переполнена, запрос отклонён` с `trace_id`, а запрос не копится в очереди. Воркер и `/async_predict` bulkhead не используют: тяжёлую модель разгружает не синхронная ручка, а очередь Kafka. Занятость слотов показывает gauge `model_in_flight`.

Сравнение выше предела модели: `RATE=500`, 20 секунд, пауза модели 1 секунда, кэш Redis очищается каждые 2 секунды, поэтому около 74% запросов идут в модель. Без ограничения `MODEL_MAX_CONCURRENCY=100000`, с ограничением `MODEL_MAX_CONCURRENCY=4` и `MODEL_QUEUE_TIMEOUT_S=0.2`:

| Режим | Ответов 200 | Ответов 503 | RPS | p50 | p95 | p99 | Вызовов модели | `model_in_flight` | Задержка `/health/live` после нагрузки |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Без bulkhead | 10001 | 0 | 476 | 1.02 с | 1.28 с | 1.38 с | 7377 | около 370 в среднем | максимум 24.3 мс |
| Bulkhead 4, очередь 0.2 с | 134 | 9867 | 472 | 207.8 мс | 333.8 мс | 438.0 мс | 83 | не больше 4 | максимум 27.4 мс |

Без ограничения все запросы ждут модель около секунды, p95 равен 1.28 с, что нарушает SLO задержки 1 с; модель одновременно обслуживает сотни вызовов. С ограничением в модель уходят 83 запроса из 10001, остальные 9867 получают быстрый `503` после 0.2 с ожидания слота, p95 снижается с 1.28 с до 333.8 мс. Метрика `model_rejected_total` выросла на 9867, `model_in_flight` не превышал 4. После снятия нагрузки `model_in_flight` вернулся к 0, пробы `/health/live` отвечают за единицы миллисекунд, зависших задач нет.

## Бонус: сквозной trace_id

`X-Request-ID` middleware лежит в `app/core/tracing.py` и подключён в `app/main.py`. Заголовок `X-Request-ID` из запроса или новый UUID кладётся в `contextvars`, возвращается в заголовке ответа, сохраняется в колонке `trace_id` таблицы `outbox`. Relay передаёт его заголовком `trace_id` сообщения Kafka, воркер читает заголовок и кладёт в контекст на время обработки события. В лейблы метрик `trace_id` не попадает.

`setup_logging` в `app/core/logging.py` пишет JSON-строки в stdout и `logs/<PROCESS_NAME>.log` (по умолчанию `logs/app.log`), поля строки: `time`, `level`, `logger`, `function`, `line`, `process`, `message`, `trace_id`. Поле `trace_id` берётся из контекста, при его отсутствии пишется `-`. В проверке процессы запущены с `PROCESS_NAME=api`, `PROCESS_NAME=relay`, `PROCESS_NAME=worker`. Перед проверкой база наполняется скриптом `scripts/seed.py`, затем один вызов, пауза на асинхронную обработку и `grep` по логам всех процессов:

```bash
python scripts/seed.py
curl -i -X POST http://localhost:8000/async_predict \
  -H 'Content-Type: application/json' \
  -H 'X-Request-ID: trace-demo-1' \
  -d '{"item_id": 1}'
sleep 5
grep trace-demo-1 logs/api.log logs/relay.log logs/worker.log
```

Строки API:

```json
{"time": "...", "level": "INFO", "logger": "app.routers.moderation", "function": "async_predict", "line": 36, "process": 867126, "message": "async_predict item_id=1 task_id=1", "trace_id": "trace-demo-1"}
{"time": "...", "level": "INFO", "logger": "app.main", "function": "log_requests", "line": 77, "process": 867126, "message": "POST /async_predict -> 200 за 11.5 мс", "trace_id": "trace-demo-1"}
```

Строки relay: строка события получает `trace_id` запроса, итоговая строка пачки пишется с `trace_id` `"-"`.

```json
{"time": "...", "level": "INFO", "logger": "app.repositories.moderation", "function": "publish_unpublished", "line": 303, "process": 867029, "message": "Relay отправил событие aed83652-0e4c-4edb-ac63-f5bc7cf2885d", "trace_id": "trace-demo-1"}
{"time": "...", "level": "INFO", "logger": "app.repositories.moderation", "function": "publish_unpublished", "line": 316, "process": 867029, "message": "Relay отправил 1 событий", "trace_id": "-"}
```

Строка воркера:

```json
{"time": "...", "level": "INFO", "logger": "__main__", "function": "_handle_message", "line": 249, "process": 867031, "message": "Сообщение moderation.requests:0:5 обработано за 1 попыток", "trace_id": "trace-demo-1"}
```

Значения `time`, `process`, идентификатора события, координат сообщения и номера строки зависят от запуска и версии кода; поля и тексты сообщений соответствуют `app/core/logging.py` и журналам проверки.

## Кэширование результатов

Кэш лежит в Redis и хранит два вида значений: результат по объявлению (`prediction:item:<id>`) и результат задачи модерации (`prediction:task:<id>`). Время жизни 300 секунд: карточку объявления правят редко, за это время изменение доезжает до кэша обычным запросом, а устаревшее значение не живёт долго. Задачи в статусе `pending` не кэшируются, потому что их состояние меняет воркер, и кэш отдавал бы устаревший ответ. Завершённый и упавший статус уже не меняются и живут в кэше до TTL. Закрытие объявления сбрасывает кэш сразу, не дожидаясь TTL.

## Закрытие объявления

`POST /close?item_id=1` отмечает объявление закрытым, удаляет его задачи модерации и сбрасывает ключи кэша по объявлению и по каждой удалённой задаче. Ответ: `{"item_id": 1, "is_closed": true}`.

## Коды ответа

| Код | Условие | Тело |
| --- | --- | --- |
| 200 | запрос обработан | `true`, `false` или объект ручки |
| 400 | валидация не пройдена или объявление не найдено в `/simple_predict` | `{"detail": ..., "errors": [...]}` |
| 404 | объявление или задача не найдены в ручках модерации и закрытия | `{"detail": ...}` |
| 500 | сбой сервиса | `{"detail": "Внутренняя ошибка сервиса"}` |
| 503 | таймаут модели, исчерпан пул PostgreSQL или недоступна база в `/health/ready` | `{"detail": ...}` |

## Запуск окружения

```bash
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pip install -r requirements.txt
pgmigrate -d db -t latest -c postgresql://postgres:postgres@localhost:5435/hw migrate
```

Топики `moderation.requests` на 3 партиции и `moderation.requests.dlq` на 1 партицию создаются скриптом. Redpanda Console доступна на `http://localhost:8080`. Все переменные окружения, значения по умолчанию и назначение перечислены в разделе «Настройки сервиса»; чтение идёт через `app/settings.py`.

## Запуск процессов

Шаг 1, сервис: `PROCESS_NAME=api uvicorn app.main:app --host 0.0.0.0 --port 8000 --no-access-log`. На Linux Prometheus в контейнере ходит к хосту через `host.docker.internal`, поэтому сервис должен слушать все интерфейсы. Флаг `--no-access-log` использован в нагрузочных замерах, чтобы не дублировать строки запросов: приложение само пишет строку в `app.main`. Для разработки допустим `fastapi dev app/main.py --host 0.0.0.0`, он добавляет свой access log. Лог процесса пишется в `logs/api.log`.

Шаг 2, relay: `PROCESS_NAME=relay python -m jobs.outbox_relay`. Метрики на `:8002` (переменная `RELAY_METRICS_PORT`), лог в `logs/relay.log`.

Шаг 3, воркер: `PROCESS_NAME=worker python -m jobs.moderation_worker`. Метрики на `:8001` (переменная `WORKER_METRICS_PORT`), лог в `logs/worker.log`.

Шаг 4, монитор: `PROCESS_NAME=monitor python -m jobs.moderation_monitor`, строка для cron лежит в `jobs/crontab.example`, запуск раз в 5 минут. Лог процесса пишется в `logs/monitor.log`, строка метрик дописывается в `MONITOR_LOG_PATH` (`logs/moderation_monitor.log`). Монитор собирает число задач в `pending` и возраст самой старой, число неотправленных строк outbox и возраст самой старой, число задач `failed` за последний час и флаг `"alert": true`, если возраст самой старой задачи в `pending` или самой старой неотправленной строки outbox больше `MONITOR_ALERT_AGE_SECONDS` (по умолчанию 10 минут). Наложение запусков запрещено сессионной advisory-блокировкой PostgreSQL: монитор вызывает `pg_try_advisory_lock` с ключом `MONITOR_LOCK_KEY`; если блокировку взять не удалось, пропущенный запуск пишет `"ok": true, "skipped": true, "locked": true`. После сбора метрик монитор удаляет опубликованные строки outbox старше `OUTBOX_RETENTION_DAYS` и строки `processed_events` старше `PROCESSED_EVENTS_RETENTION_DAYS`, счётчики удаления пишутся в поля `outbox_cleanup_deleted` и `processed_events_cleanup_deleted`; индексы для этой очистки добавляет миграция V005. При ошибке базы пишется строка `"ok": false` с текстом ошибки.

Шаг 5, нагрузка: `python scripts/seed.py`, затем `docker compose --profile load run --rm -e RATE=20 -e DURATION=30s k6 run /scripts/k6.js`.

## Аудит решений

После ответа `/predict` и `/simple_predict` фоновая задача FastAPI дописывает строку в `logs/predictions.jsonl` с полями `timestamp`, `item_id`, `is_violation`, `endpoint`. Терминальные ответы `GET /moderation_result/{task_id}` со статусом `completed` или `failed` тоже дописывают строку через `BackgroundTasks` с полями `timestamp`, `task_id`, `item_id`, `status`, `is_violation`, `error_message`, `trace_id`, `endpoint`. Если сервис перезапустится сразу после ответа, запись аудита может потеряться: `BackgroundTasks` выполняется в процессе уже после отправки ответа, и при аварийной остановке задача не успевает отработать; это ограничение касается обоих видов аудита. Создание задачи модерации устроено иначе, потому что потеря задачи недопустима: задача и событие пишутся в PostgreSQL в одной транзакции до ответа клиенту, поэтому перезапуск их не теряет.

## Тесты

Тестов 180: 58 юнит и 122 интеграционных. Команды: `pytest -q -m "not integration"` запускает 58 юнит-тестов без PostgreSQL и Redis, потому что интеграционные фикстуры пропускаются по маркеру; `pytest -q -m integration` запускает 122 интеграционных теста при поднятой базе и свободном Redis; `pytest -q` запускает все 180 тестов. Интеграционные тесты помечены `@pytest.mark.integration`. Kafka в тестах не нужна: публикатор и потребитель подменяются, `asyncio.sleep` патчится, чтобы тесты не ждали backoff, задержка модели выключается переменными `MODEL_DELAY_MIN_S=0`, `MODEL_DELAY_MAX_S=0`. Данные готовятся фикстурами, перед каждым интеграционным тестом таблицы и ключи кэша очищаются, повторный прогон даёт тот же результат.

## База данных

Схема лежит в `db/migrations`. Таблицы `users` и `items` связаны через `items.seller_id`, таблица `moderation_results` хранит задачи модерации, `outbox` хранит неотправленные события, `processed_events` хранит отметки об обработке, колонка `items.is_closed` отмечает закрытые объявления. Миграция V005 добавляет индексы `outbox_published_at_idx` и `processed_events_processed_at_idx` для очистки старых строк монитором. Строка подключения задаётся переменной `DATABASE_URL`, по умолчанию `postgresql://postgres:postgres@localhost:5435/hw`. Схема OpenAPI доступна по адресу `http://127.0.0.1:8000/docs`.

## Структура

`app/settings.py` центральные настройки из переменных окружения, `app/routers/` обработчики, `app/services/` правило предсказания, обработка событий и закрытие объявления, `app/repositories/` доступ к данным, outbox и кэш Redis, `app/schemas/` схемы входа и выхода, `app/db.py` пул соединений, `app/core/` логирование, обработка ошибок, аудит, клиент Redis, метрики и middleware, `db/` миграции от V001 до V005, `docker/redpanda/` создание топиков, `jobs/` relay, воркер, монитор и пример crontab, `observability/` конфигурация Prometheus, правила алертов и provisioning Grafana, `load/` сценарий k6, `scripts/` наполнение базы, `docs/` скриншоты, `tests/` тесты pytest.

## Ограничения

1. Правило учитывает признак подтверждения и количество изображений, текст и категория не разбираются.
2. Поле `violations_qty` хранится в базе и в правиле не участвует.
3. Аутентификация запросов отсутствует.
4. При неожиданной ошибке воркер завершает цикл потребления без коммита offset текущего сообщения, после очистки ресурсов процесс выходит; сообщение будет доставлено заново при следующем запуске.
5. Задержка модели имитируется случайной паузой, настоящая модель не подключена.
6. Предел около 700 запросов в секунду измерен на одном процессе uvicorn и одном ядре; для большего трафика нужно несколько процессов или реплик.
7. Нагрузочный генератор k6 работает в Docker на той же машине и на высоких темпах конкурирует за CPU с сервисом, поэтому фактический RPS падает вместе с ростом задержки.
