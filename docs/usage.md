# Запуск и использование

## Требования

Понадобятся Docker в режиме Linux-контейнеров, Docker Compose 2.24.4 или новее и свободные локальные порты `8080–8083` и `9090`. Для проверок нужен Python 3.10+. Версии Go и .NET закреплены в образах сборки.

## Развёртывание

Из корня репозитория подготовьте `deploy/compose/.env` по образцу `deploy/compose/.env.example`. Перед первым запуском выберите три независимых буквенно-цифровых пароля для PostgreSQL и двух сервисных ролей. Роли инициализируются при создании пустого тома.

```powershell
$stack = @('--env-file', 'deploy/compose/.env', '-f', 'deploy/compose/compose.yaml', '-f', 'deploy/compose/compose.multi-agent.yaml')
docker compose @stack up --build -d --wait --wait-timeout 180
docker compose @stack ps
```

Конфигурация запускает три агента. Для одного агента передайте только `deploy/compose/compose.yaml`. Control API доступен на `127.0.0.1:8080`, Results Service — на `127.0.0.1:8081`, основной Load Agent — на `127.0.0.1:8082`, Demo Target — на `127.0.0.1:8083`, Prometheus — на `127.0.0.1:9090`. PostgreSQL, Kafka и управляющий gRPC используют внутреннюю сеть Compose.

## Нагрузочный тест

Пример создаёт тест против Demo Target с общим темпом 300 запросов в секунду на 20 секунд. Адрес `demo-target:8080` разрешается внутри сети агентов. Запускайте нагрузку только против сервисов, для которых у вас есть разрешение.

```powershell
$control = 'http://127.0.0.1:8080'
$results = 'http://127.0.0.1:8081'
$scenario = Invoke-RestMethod "$control/scenarios" -Method Post -ContentType 'application/json' -Body (@{
    name = 'demo-300-rps'
    method = 'GET'
    url = 'http://demo-target:8080/'
    headers = @{}
    targetRps = 300
    durationSeconds = 20
    requestTimeoutMs = 1000
    concurrencyLimit = 32
} | ConvertTo-Json)
$run = Invoke-RestMethod "$control/runs" -Method Post -ContentType 'application/json' -Body (@{
    scenarioId = $scenario.id
} | ConvertTo-Json)
Invoke-RestMethod "$control/runs/$($run.id)"
```

Чтобы остановить активный запуск, отправьте `POST /runs/{id}/stop`.

```powershell
Invoke-RestMethod "$control/runs/$($run.id)/stop" -Method Post
```

Запросите отчёт, когда запуск завершится. Если Results Service ещё собирает измерения, повторите запрос до `Complete` или `Incomplete`. До сохранения манифеста API отчётов может вернуть `404`.

```powershell
$report = Invoke-RestMethod "$results/runs/$($run.id)/report"
$report | ConvertTo-Json -Depth 8
$assignment = $report.assignments[0].assignmentId
Invoke-RestMethod "$results/runs/$($run.id)/timeline?assignmentId=$assignment&limit=20"
```

Для следующей страницы временного ряда передайте значение `nextAfter` в параметре `after`. Описание управляющего API доступно через `GET /openapi.json`.

## Диагностика и проверки

На выделенном тестовом стенде с тремя агентами запустите сквозную проверку. Она создаёт тестовые данные, пересоздаёт Demo Target и моделирует сбои Kafka, агента и координатора.

```powershell
python tests/infrastructure/system_verification.py --project latencystorm --env-file deploy/compose/.env
```

Имя `latencystorm` соответствует приведённой конфигурации. Если запускали Compose с `-p`, передайте скрипту то же имя. Проверка интенсивности использует трёхсекундный прогрев, 15-секундное окно измерения и допуск ±5%.

Для проверок сборки и контрактов используйте команды из корня репозитория.

```powershell
docker build -f tests/infrastructure/Dockerfile.verify --target export --output type=local,dest=.artifacts/infrastructure .
python scripts/verify-contracts.py
```

## Остановка

```powershell
docker compose @stack down
```

Команда сохраняет именованные тома PostgreSQL и Prometheus. Журнал Kafka находится в файловой системе контейнера. Для временной остановки с сохранением контейнеров используйте `docker compose @stack stop`.
