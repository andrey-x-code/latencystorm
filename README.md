# LatencyStorm

[English](#english) · [Русский](#русский)

## English

LatencyStorm is a distributed load-testing platform for HTTP services. It helps you measure how much traffic a service can handle, how latency changes under load, and which errors occur.

Control API distributes the configured request rate across agents. The agents send HTTP requests and publish measurements to Kafka. Results Service stores aggregates in PostgreSQL and reports the observed request rate, response codes, skipped requests, and latency percentiles. Prometheus provides metrics during a test run.

[Documentation and usage examples](docs/eng/README_eng.md)

## Русский

LatencyStorm — платформа распределённого нагрузочного тестирования HTTP-сервисов. Она помогает измерить, какую интенсивность выдерживает сервис, как меняются задержки и какие ошибки возникают под нагрузкой.

Control API распределяет заданный RPS между агентами. Агенты отправляют запросы и передают измерения через Kafka. Results Service сохраняет агрегаты в PostgreSQL и предоставляет отчёты с фактической интенсивностью, кодами ответов, пропусками и перцентилями задержки. Prometheus позволяет наблюдать за системой во время теста.

[Документация и примеры использования](docs/ru/README_ru.md)

[License / Лицензия](LICENSE)
