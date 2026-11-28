# Наблюдаемость MVP

Prometheus доступен на `http://127.0.0.1:9090`. На странице **Targets** базовый стенд показывает четыре приложения. С `compose.stage07.yaml` Prometheus обнаруживает ещё два агента через DNS Compose и опрашивает все шесть экземпляров каждые пять секунд.

## Диагностика в PromQL

| Что проверить | Запрос |
| --- | --- |
| Доступность HTTP-экспорта | `up{job="latencystorm"}` |
| Готовность зависимостей | `latencystorm_service_ready` |
| Заданный RPS во время генерации | `sum(latencystorm_generator_target_rps)` |
| RPS стартов и завершений | `sum(rate(latencystorm_generator_started_total[30s]))` и `sum(rate(latencystorm_generator_finished_total[30s]))` |
| Пропуски из-за позднего пробуждения и лимита конкурентности | `rate(latencystorm_generator_skipped_late_total[30s])` и `rate(latencystorm_generator_skipped_concurrency_total[30s])` |
| Активные запросы и очередь Kafka по агентам | `latencystorm_generator_active_requests` и `latencystorm_generator_queue_size` |
| p95 задержки цели | `histogram_quantile(0.95, sum by (le) (rate(latencystorm_demo_request_duration_seconds_bucket[30s])))` |
| p95 задержки HTTP на стороне генератора | `histogram_quantile(0.95, sum by (le) (rate(latencystorm_generator_http_duration_seconds_bucket[30s])))` |
| p95 отставания планировщика по агентам | `histogram_quantile(0.95, sum by (instance, le) (rate(latencystorm_generator_scheduler_lag_seconds_bucket[30s])))` |
| Открытые управляющие сессии и зарегистрированные агенты | `latencystorm_control_grpc_sessions` и `latencystorm_control_agents_available` |
| Среднее время обработки записи с подтверждением Kafka offset | `rate(latencystorm_results_processing_seconds_total[30s]) / rate(latencystorm_results_processed_total[30s])` |
| Потери в очереди и исчерпание бюджета публикации | `rate(latencystorm_generator_queue_dropped_total[30s])` и `rate(latencystorm_generator_publish_errors_total[30s])` |

Рост задержки цели при росте `skipped_concurrency_total` показывает насыщение лимита активных запросов. Отставание измеряется от самого старого необработанного слота до наблюдения планировщиком, один раз за обработанную группу слотов. Рост `skipped_late_total` показывает, сколько слотов потеряно из-за отставания. `agents_available` отражает зарегистрированные сессии. Занятость агента определяется отдельно, на уровне конкретного запуска.

Транспортные исходы имеют отдельные счётчики `transport_errors_total`, `timeouts_total`, `cancelled_total` и `body_limit_total` с префиксом `latencystorm_generator_`. `http_errors_total` считает HTTP-ответы с кодами от 400. Метрики Go включают горутины, память кучи и циклы GC, метрики .NET включают управляемую память, потоки пула и сборки поколения 2.

Ряды описывают процессы и сбрасываются при перезапуске. Общие перцентили вычисляются по объединённым корзинам, а метрики короткого запуска могут сглаживаться интервалом scrape. Для точных итогов используйте отчёт запуска. Корреляционные поля `runId`, `assignmentId` и `agentId` доступны в структурированных логах назначения. Значения этих полей и URL исключены из меток Prometheus.

## Сквозная проверка

Из корня репозитория поднимите стенд с тремя агентами.

```sh
docker compose --env-file deploy/compose/.env.example -f deploy/compose/compose.yaml -f deploy/compose/compose.stage07.yaml up -d --build --wait
python tests/infrastructure/stage09.py
```

Установите `DEMO_DELAY_MS=250` в окружении текущей оболочки, затем пересоздайте цель и повторите проверку.

```sh
docker compose --env-file deploy/compose/.env.example -f deploy/compose/compose.yaml -f deploy/compose/compose.stage07.yaml up -d --no-deps --wait demo-target
python tests/infrastructure/stage09.py --slow
```

Сценарий использует 60 RPS в течение 15 секунд с одним активным запросом на агент. Во втором прогоне среднее время обработки на цели превышает 200 мс, а число пропущенных слотов по лимиту конкурентности превышает число стартов. Отставание при позднем пробуждении отдельно проверяет `TestDelayedScheduler` с управляемыми часами.
