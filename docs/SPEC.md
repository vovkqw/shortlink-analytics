# ShortLink Analytics — техническое задание

## Цель

Сервис принимает длинный URL, выдаёт короткий код и перенаправляет по нему
пользователей. Каждый успешный редирект становится событием для аналитики:
клики, уникальные посетители, referer и тип устройства доступны через API
статистики.

Проект локальный и учебно-практический: один API-инстанс, один consumer и
Docker Compose. Он не заменяет production-платформу с TLS, ролями и
мультитенантностью.

## Границы

Входит:

- создание коротких ссылок с необязательным `custom_code` и `expires_at`;
- публичный редирект по коду;
- асинхронная запись кликов через Kafka в ClickHouse;
- статистика за диапазон с группировкой по часу или дню;
- health/readiness, метрики Prometheus и Grafana-дашборд;
- unit, integration и e2e-тесты, Docker Compose и CI.

Не входит:

- веб-интерфейс, регистрация, OAuth и роли;
- редактирование и удаление ссылок через API;
- несколько тенантов, биллинг и квоты;
- TLS, Kubernetes, внешний load-balancer и production secrets manager;
- GeoIP, антифрод и проверка репутации целевого URL.

## API

Базовый путь API — `/api/v1`; используется статический ключ `X-API-Key`.
Редирект `/r/{code}` публичный. Ошибки имеют формат
`application/problem+json` с полями `type`, `title`, `status`, `detail`,
`instance`.

| Метод | Путь | Вход | Успех | Ошибки |
|---|---|---|---|---|
| `POST` | `/api/v1/links` | JSON `url`, `expires_at?`, `custom_code?`; заголовок `Idempotency-Key` опционален | `201` и `{code, short_url, target_url, created_at, expires_at}` | `400`, `401`, `409`, `422`, `429`, `503` |
| `GET` | `/r/{code}` | код в пути | `302`, `Location`, `Cache-Control: no-store` | `404`, `410`, `503` |
| `GET` | `/api/v1/links/{code}/stats` | `from`, `to`, `group=hour` или `group=day` | `200` с `total_clicks`, `unique_visitors`, `series`, `top_referers`, `devices` | `400`, `401`, `404`, `503` |
| `GET` | `/healthz` | — | `200` | — |
| `GET` | `/readyz` | — | `200`, если PostgreSQL и Redis доступны | `503` |
| `GET` | `:9091/metrics` | — | Prometheus text format | — |

`POST /links` дополнительно поддерживает идемпотентный повтор: одинаковый
`Idempotency-Key` и одинаковое тело возвращают тот же код, другое тело — `422`.
Ключ API сравнивается за постоянное время; в логи он не попадает.

## Данные

### PostgreSQL

```sql
links(
  id BIGSERIAL PRIMARY KEY,
  code TEXT UNIQUE NOT NULL CHECK (code ~ '^[A-Za-z0-9]{5,10}$'),
  target_url TEXT NOT NULL CHECK (char_length(target_url) BETWEEN 8 AND 2048),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ,
  disabled BOOLEAN NOT NULL DEFAULT false
)
```

PostgreSQL — источник истины для ссылок. Код уникален, `expires_at` может быть
NULL, `disabled` задаётся вне HTTP API.

### ClickHouse

```text
clicks(
  event_id UUID,
  link_code LowCardinality(String),
  clicked_at DateTime64(3, 'UTC'),
  ingested_at DateTime64(3, 'UTC') DEFAULT now64(3),
  ip_hash String,
  user_agent String,
  referer String,
  device LowCardinality(String)
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (link_code, clicked_at, event_id)
TTL toDateTime(clicked_at, 'UTC') + INTERVAL 180 DAY
```

`clicks_hourly` — `AggregatingMergeTree` с полями `link_code`, `hour`,
`clicks`, `unique_state`; её наполняет materialized view
`clicks_hourly_mv`. Сырые данные и агрегаты хранятся 180 дней. Kafka хранит
события 7 дней.

## Pipeline

```text
Client -> API -> PostgreSQL
              -> Redis cache -> redirect 302
              -> producer buffer -> Kafka link.clicks
Kafka -> consumer -> Redis dedup -> ClickHouse clicks/hourly -> stats API
```

API не ждёт Kafka и ClickHouse. Producer пишет событие в фоновую goroutine;
consumer читает батчами, вставляет данные и коммитит офсеты после успешной
вставки. Статистика читает raw или MV в зависимости от диапазона.

## Поведение при отказах

| Отказ | Редирект | Создание | Статистика | Readiness |
|---|---|---|---|---|
| PostgreSQL | `503` для незакэшированного кода, кэшированный код работает | `503` | `503` | `503` |
| Redis | `302` через PostgreSQL, cache fail-open | работает | работает | `503` |
| Kafka | `302`, событие может быть потеряно или остаться в буфере | работает | работает по уже записанным кликам | `200` |
| ClickHouse | `302` | работает | `503` | `200` |

При переполнении буфера producer клик теряется, но HTTP-редирект остаётся
успешным. Потеря учитывается метрикой
`clicks_produced_dropped_total{reason="buffer_full"}`.

## NFR

- Redirect p99 — не более 50 мс при 200 rps на локальном стенде.
- Пропускная способность consumer — не менее 5000 событий/с в изолированном
  тесте.
- Stats p95 — не более 300 мс на диапазоне 7 дней при 20 rps.
- HTTP-сервер: `ReadHeaderTimeout=5s`, `ReadTimeout=10s`,
  `WriteTimeout=15s`, `IdleTimeout=60s`.
- Rate limit — in-memory на один инстанс; при 50 rps и burst 100 серия
  запросов получает `429`.
- Сырые клики и агрегаты ClickHouse хранятся 180 дней; Kafka — 7 дней;
  dedup в Redis — 24 часа.
- Секреты и dev-значения не попадают в git; сырой IP не хранится.

## Non-goals

Проект не обещает exactly-once, горизонтальное масштабирование без общих
лимитеров, production SLA, защиту от open redirect, многоарендность или
работу с приватными сетями как SSRF-фильтр. Эти ограничения перечислены в
README и учитываются при развитии.
