# ShortLink Analytics

Сервис коротких ссылок с аналитикой кликов в реальном времени. Go API,
PostgreSQL, Redis, Kafka и ClickHouse в одном Docker Compose-стеке.

[![CI](https://github.com/vovkqw/shortlink-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/vovkqw/shortlink-analytics/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.27.4-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

![Демо: создание ссылки, редирект и статистика](docs/img/demo.gif)


## Что внутри

- **Быстрый редирект:** Redis cache-aside, `singleflight` и PostgreSQL как
  источник истины.
- **Асинхронная аналитика:** producer → Kafka → consumer → ClickHouse;
  редирект не ждёт аналитическое хранилище.
- **Надёжная доставка:** at-least-once, коммит офсетов после вставки,
  дедупликация через Redis и `ReplacingMergeTree`.
- **Наблюдаемость:** Prometheus, 7-панельный Grafana dashboard, алерты на
  latency, drops, lag и ошибки ClickHouse.
- **Проверяемость:** unit, integration на testcontainers, e2e и локальный k6
  benchmark.

![Grafana dashboard](docs/img/dashboard.png)


## Стек

| Слой | Технологии |
|---|---|
| API | Go 1.27, `net/http`, chi, `log/slog` |
| Метаданные | PostgreSQL 16 |
| Кэш и служебные ключи | Redis 7 |
| Поток кликов | Apache Kafka 3.9 |
| Аналитика | ClickHouse 24.8 |
| Наблюдаемость | Prometheus, Grafana, kafka-exporter |
| Запуск | Docker Compose, distroless-образы |

## Как работает

```mermaid
flowchart LR
    U[Пользователь] --> API[Go API]
    API --> PG[(PostgreSQL)]
    API --> R[(Redis)]
    API --> K[(Kafka)]
    K --> C[Consumer]
    C --> R
    C --> CH[(ClickHouse)]
    P[Prometheus] --> API
    P --> C
    G[Grafana] --> P
```

1. API валидирует URL, создаёт запись в PostgreSQL и инвалидирует
   `link:{code}` в Redis.
2. Редирект читает Redis; при промахе идёт в PostgreSQL, применяет
   `singleflight` и возвращает `302` с `Cache-Control: no-store`.
3. Producer кладёт `ClickEvent` в ограниченный буфер и отправляет его в Kafka.
4. Consumer проверяет `event_id` в Redis, вставляет батч в ClickHouse и
   коммитит офсеты только после успешной вставки.
5. Stats API читает сырые клики или часовые агрегаты; Prometheus собирает
   метрики, Grafana показывает состояние pipeline.

## Быстрый старт

```bash
cp .env.example .env
make up
make ps
make check
```

`make up` собирает API и consumer, поднимает PostgreSQL, Redis, Kafka и
ClickHouse, применяет миграции и ждёт healthcheck. API доступен на
<http://localhost:8080>, метрики — на <http://localhost:9091/metrics>.
Dashboard и Prometheus: `make observability`.

## API

Базовый путь — `/api/v1`; для API нужен заголовок `X-API-Key`. Редирект
публичный.

| Метод | Путь | Назначение | Ответы |
|---|---|---|---|
| `POST` | `/api/v1/links` | Создать ссылку | `201`, `400`, `401`, `409`, `422`, `429`, `503` |
| `GET` | `/r/{code}` | Перейти по короткому коду | `302`, `404`, `410`, `503` |
| `GET` | `/api/v1/links/{code}/stats` | Статистика по ссылке | `200`, `400`, `401`, `404`, `503` |

Создание ссылки:

```bash
# API key из локального .env
export API_KEY="$(sed -n 's/^API_KEY=//p' .env)"

curl -sS -X POST http://localhost:8080/api/v1/links \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://example.com"}'
```

Служебные эндпоинты: `/healthz`, `/readyz`, `/metrics` на `9091`. Readiness проверяет PostgreSQL и Redis: редирект не зависит от Kafka/ClickHouse.

## Тесты

```bash
make test                 # unit-тесты, Docker не нужен
make test-integration     # testcontainers: PostgreSQL, Redis, Redpanda, ClickHouse
make e2e                  # smoke против запущенного compose-стека
```

Unit-тесты покрывают HTTP, кэш, producer, consumer и статистику; integration работает с реальными хранилищами; e2e проверяет весь сценарий.

## Производительность

Локальный замер на Apple M5, Docker Desktop (10 CPU / 8 ГБ), k6 на той же
машине, 1000 горячих ссылок, Go 1.27.4. Это не SLA и не сетевой benchmark.

| Сценарий | RPS | p50 | p95 | p99 | Ошибки |
|---|---:|---:|---:|---:|---:|
| Redirect, 200 rps / 3 мин | 200 | 0,74 мс | 1,66 мс | 2,04 мс | 0% |
| Redirect, 500 rps / 1 мин | 500 | 0,50 мс | 1,15 мс | 1,76 мс | 0% |
| Stats, 20 rps / 1 мин, 7 дней | 20 | 9,6 мс | 13,9 мс | 18,1 мс | 0% |

Воспроизвести: `make bench` или `make bench-full`. Подробный вывод и
оговорки — в [`bench/results.txt`](bench/results.txt). На пике 500 rps
`PRODUCER_BUFFER=50000`; потерь в `buffer_full` в текущем прогоне нет.

## Ограничения

- Один инстанс API: rate limit и `singleflight` хранятся в памяти.
- Kafka и ClickHouse не входят в readiness; при их отказе редирект работает,
  но аналитика деградирует.
- `ReplacingMergeTree` схлопывает дубли не мгновенно; точные raw-запросы
  используют `FINAL`, а `clicks_hourly` может кратковременно завышаться.
- Прямое изменение `disabled`/`expires_at` в PostgreSQL в обход
  `SetDisabled` может отдаваться из кэша до истечения TTL.
- Open redirect: API принимает произвольные http/https URL; для публичного
  продукта нужен allowlist доменов или страница предупреждения.
- В локальном Compose нет TLS и production-хранилища секретов.

## Документация

API, данные, pipeline, отказы и NFR — в [`docs/SPEC.md`](docs/SPEC.md); ключевые компромиссы — в [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Лицензия

[MIT](LICENSE).
