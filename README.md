# ВышМаркет — асинхронное межсервисное взаимодействие (ДЗ №4, КПО)

Два микросервиса маркетплейса: **Orders Service** (заказы) и **Payments Service**
(счета и оплата). Создание заказа **асинхронно** запускает оплату через брокер
сообщений NATS JetStream, при этом гарантируется:

- доставка сообщений **at-least-once**;
- **effectively exactly-once** при списании денег: даже если событие придёт
  дважды, баланс уменьшится ровно один раз на заказ;
- параллельные операции по балансу не «ломают» учёт (атомарная
  compare-and-swap инструкция над счётчиком).

## Стек

- C# / .NET 8, ASP.NET Core Minimal API
- PostgreSQL + EF Core 8 (`Npgsql.EntityFrameworkCore.PostgreSQL`)
- NATS JetStream (at-least-once, durable consumers, дедупликация по `Nats-Msg-Id`)
- Docker + Docker Compose, Swagger UI

## Архитектура

```
            клиент (Postman / Swagger / smoke-тестер)
                     |  X-User-Id: <user_id>
        +------------+------------+
        |                         |
        v                         v
+---------------+           +------------------+
| Orders Service|           | Payments Service |
|     :8001     |           |      :8002       |
|  PostgreSQL   |           |   PostgreSQL     |
|   (orders)    |           |   (payments)     |
+-------+-------+           +---------+--------+
        |                           ^
        | 1. INSERT order(PENDING)   |
        |    + outbox  [1 tx]        |
        |                           |
        | 2. OutboxDispatcher        |
        |    публикует событие       |
        v                           |
   NATS JetStream  "payments.order.created"
        |                           |
        | 3. Inbox (dedup) + CAS-списание
        |    + outbox результата [1 tx]
        |                           |
        | 4. OutboxDispatcher        |
        v                           |
   NATS JetStream  "payments.order.result"
        |
        | 5. UPDATE status PENDING -> PAID/FAILED (идемпотентно)
        v
   Orders Service
```

| Сервис | Порт | Ответственность |
|---|---|---|
| Orders Service | 8001 | создание/просмотр заказов, Outbox для запросов на оплату, приём результата оплаты |
| Payments Service | 8002 | счета, пополнение, баланс, Inbox + Outbox, ровно одно списание на заказ |
| PostgreSQL | 5432 | две независимые базы: `orders` и `payments` |
| NATS JetStream | 4222 | шина сообщений, stream `VYSHMARKET` |

## Паттерны отказоустойчивости

### Transactional Outbox (оба сервиса)

Заказ и «намерение оплатить» пишутся **одной транзакцией** в таблицы
`orders` и `outbox_messages`. Отдельный `BackgroundService` забирает
неопубликованные строки и публикует их в JetStream, затем помечает как
опубликованные.

- упали **до** публикации → строка осталась неопубликованной → повтор;
- упали **между** публикацией и отметкой → сообщение уйдёт повторно → это
  допустимо, потому что потребитель идемпотентен.

Итог: бизнес-данные и шина не могут разойтись (нет «заказ без оплаты» и
нет «оплаты без заказа»).

### Transactional Inbox (Payments Service)

Каждое входящее сообщение вставляется в `inbox_messages` с первичным ключом
`message_id` **в той же транзакции**, что и списание:

```sql
INSERT INTO inbox_messages (message_id, processed_at_utc)
VALUES (@message_id, now())
ON CONFLICT (message_id) DO NOTHING;   -- 0 строк = дубль, выходим
```

Повторная доставка (at-least-once, ределивери после падения, повтор публикации
из Outbox) превращается в no-op.

### Exactly-once при списании денег

Второй уровень защиты — журнал списаний `order_payments` с первичным ключом
`order_id`: даже сообщение с **другим** `message_id`, но за уже обработанный
заказ, не приведёт к повторному списанию.

Само списание — атомарная CAS-инструкция (никакого read-then-write):

```sql
UPDATE accounts
SET balance = balance - @amount
WHERE id = @account_id AND balance >= @amount;   -- 0 строк = не хватает средств
```

Параллельные пополнения и списания сериализуются на уровне строки PostgreSQL,
поэтому баланс не может «сломаться».

### Идемпотентное обновление статуса заказа (Orders Service)

```sql
UPDATE orders SET status = @status
WHERE id = @order_id AND status = 'PENDING';   -- дубль события = no-op
```

Статусная машина заказа: `PENDING → PAID | FAILED`.

## Запуск

```bash
docker compose up --build
```

Система поднимается целиком: PostgreSQL → NATS → сервисы (healthcheck'и +
ретраи на стороне приложений). После этого доступны:

- Orders Service + Swagger: <http://localhost:8001/swagger>
- Payments Service + Swagger: <http://localhost:8002/swagger>

### Смоук-тест сквозного сценария

В отдельном терминале (нужен только .NET SDK):

```bash
dotnet run --project tools/SmokeTester
```

Тест проверяет: создание счёта и пополнение, **20 параллельных пополнений**
(баланс сходится точно), асинхронную оплату заказа → `PAID`, **двойную
доставку одного сообщения** (списано один раз), повторное списание за уже
оплаченный заказ (баланс не меняется) и заказ при недостатке средств → `FAILED`.

## API

Во **все** запросы передаётся заголовок `X-User-Id` (идентификатор пользователя).

### Payments Service (:8002)

| Метод | Путь | Описание |
|---|---|---|
| POST | `/api/accounts` | создать счёт (идемпотентно, баланс 0) |
| POST | `/api/accounts/topup` | пополнить счёт, тело `{"amount": 100}` |
| GET | `/api/accounts/balance` | баланс счёта |

### Orders Service (:8001)

| Метод | Путь | Описание |
|---|---|---|
| POST | `/api/orders` | создать заказ, тело `{"items":[{"name":"Ёлка","quantity":1,"price":300}]}` (или `{"amount":300}`) → **202**, статус `PENDING`, оплата уходит асинхронно |
| GET | `/api/orders` | список заказов пользователя |
| GET | `/api/orders/{id}` | статус отдельного заказа (`PENDING` / `PAID` / `FAILED`) |

Пример:

```bash
curl -X POST localhost:8002/api/accounts -H 'X-User-Id: ivan'
curl -X POST localhost:8002/api/accounts/topup -H 'X-User-Id: ivan' \
     -H 'Content-Type: application/json' -d '{"amount": 1000}'
curl -X POST localhost:8001/api/orders -H 'X-User-Id: ivan' \
     -H 'Content-Type: application/json' \
     -d '{"items":[{"name":"Новогодняя ёлка","quantity":1,"price":300}]}'
curl localhost:8001/api/orders -H 'X-User-Id: ivan'   # вскоре статус PAID
```

## Структура

```
HW4/
├── docker-compose.yml
├── infra/initdb/01-init.sql     # создание БД orders и payments
├── src/
│   ├── OrdersService/           # заказы, Outbox, приём результата оплаты
│   └── PaymentsService/         # счета, Inbox + Outbox, списание
└── tools/SmokeTester/           # сквозной смоук-тест
```
