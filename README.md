# ShortLink Analytics

Сервис коротких ссылок с аналитикой кликов: Go API, PostgreSQL, Redis, Kafka и
ClickHouse, метрики Prometheus и дашборд Grafana.

![demo](docs/img/demo.gif)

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
Grafana и Prometheus поднимаются отдельно: `make observability`.

## API

Базовый путь API — `/api/v1`; для него нужен заголовок `X-API-Key`.
Редирект публичный.

| Метод | Путь | Назначение | Ответы |
|---|---|---|---|
| `POST` | `/api/v1/links` | Создать ссылку | `201`, `400`, `401`, `409`, `422`, `429`, `503` |
| `GET` | `/r/{code}` | Перейти по короткому коду | `302`, `404`, `410`, `503` |
| `GET` | `/api/v1/links/{code}/stats` | Статистика по ссылке | `200`, `400`, `401`, `404`, `503` |

Создание ссылки:

```bash
# API key from the local .env
export API_KEY="$(sed -n 's/^API_KEY=//p' .env)"

curl -sS -X POST http://localhost:8080/api/v1/links \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://example.com"}'
```

Служебные эндпоинты: `GET /healthz`, `GET /readyz` и `GET /metrics` на порту
`9091`. `/readyz` проверяет PostgreSQL и Redis; Kafka и ClickHouse не входят
в readiness, потому что редирект от них не зависит.

## Как устроен pipeline

1. API валидирует URL и код, создаёт строку в PostgreSQL и инвалидирует
   `link:{code}` в Redis.
2. Редирект читает ссылку из Redis; при промахе идёт в PostgreSQL, применяет
   `singleflight` и возвращает `302` с `Cache-Control: no-store`.
3. Producer кладёт `ClickEvent` в ограниченный буфер и отправляет его в Kafka.
4. Consumer проверяет `event_id` в Redis, вставляет батч в ClickHouse и только
   после успешной вставки коммитит офсеты.
5. Статистика читает сырые клики или часовые агрегаты ClickHouse; Prometheus
   собирает latency, cache, drops, insert errors и consumer lag.

## Тесты

```bash
make test                 # unit-тесты, Docker не нужен
make test-integration     # testcontainers: PostgreSQL, Redis, Redpanda, ClickHouse
make e2e                  # smoke против запущенного compose-стека
```

Unit-тесты покрывают HTTP-обработчики, кэш, продюсер, консьюмер и статистику.
Integration-тесты проверяют реальные PostgreSQL, Redis и ClickHouse; e2e
создаёт ссылку, проверяет редирект, статистику и consumer metrics.

## Производительность

Локальный замер на Apple M5, Docker Desktop (10 CPU / 8 ГБ), k6 на той же
машине, 1000 горячих ссылок, Go 1.27.4. Это не SLA и не сетевой benchmark.

| Сценарий | RPS | p50 | p95 | p99 | Ошибки |
|---|---:|---:|---:|---:|---:|
| Redirect, 200 rps / 3 мин | 200 | 0,74 мс | 1,66 мс | 2,04 мс | 0% |
| Redirect, 500 rps / 1 мин | 500 | 0,50 мс | 1,15 мс | 1,76 мс | 0% |
| Stats, 20 rps / 1 мин, 7 дней | 20 | 9,6 мс | 13,9 мс | 18,1 мс | 0% |

Воспроизвести: `make bench` (seed и короткий сценарий) или `make bench-full`
(seed, redirect, 1M events и stats). Подробный вывод и оговорки — в
[`bench/results.txt`](bench/results.txt).
Поток кликов при пике 500 rps не терялся при `PRODUCER_BUFFER=50000`;
проверять на другой машине нужно отдельно.

## Документация

- [`docs/SPEC.md`](docs/SPEC.md) — цель, API, данные, отказы и NFR.
- [`docs/DECISIONS.md`](docs/DECISIONS.md) — ключевые архитектурные компромиссы.

## Ограничения

- Один инстанс API: rate limit и `singleflight` хранятся в памяти.
- Kafka и ClickHouse не входят в readiness; при их отказе редирект работает,
  но аналитика временно деградирует.
- `ReplacingMergeTree` схлопывает дубли не мгновенно; точные raw-запросы
  используют `FINAL`, а агрегаты `clicks_hourly` могут кратковременно
  завышаться при повторной доставке.
- Прямое изменение `disabled`/`expires_at` в PostgreSQL в обход `SetDisabled`
  может отдаваться из кэша до истечения TTL.
- Open redirect: API принимает произвольные http/https URL; для публичного
  продукта нужен allowlist доменов или страница предупреждения.
- В локальном Compose нет TLS и production-хранилища секретов.

## Лицензия

[MIT](LICENSE).
