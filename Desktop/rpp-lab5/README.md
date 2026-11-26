# Лабораторная работа №5 — Бонусная программа на микросервисах

Проект реализует асинхронную обработку операций бонусной программы с использованием FastAPI, RabbitMQ, PostgreSQL, SQLAlchemy и Docker Compose.

## Запуск

Требуется установленный и запущенный Docker Desktop.

В PowerShell из каталога проекта:

```powershell
docker compose up --build
```

Остановка:

```powershell
docker compose down
```

Остановка с удалением данных БД и RabbitMQ:

```powershell
docker compose down -v
```

## Интерфейсы

- API Swagger: http://localhost:8000/docs
- Notifier Swagger: http://localhost:8001/docs
- Analytics Swagger: http://localhost:8002/docs
- RabbitMQ Management: http://localhost:15672

Логин и пароль RabbitMQ: `loyalty_user` / `loyalty_pass`.

## Пример покупки

POST `http://localhost:8000/operations`

```json
{
  "operation_id": "S12-K03-000154",
  "type": "purchase",
  "customer_id": "C1042",
  "store_id": "S12",
  "check_number": "S12-000154",
  "amount": "2490.00",
  "occurred_at": "2026-11-10T14:32:05+07:00"
}
```

Ожидаемый ответ API: HTTP 202 и идентификатор операции. После обработки worker можно проверить:

- GET `/operations/S12-K03-000154`
- GET `/accounts/C1042`
- GET `http://localhost:8001/notifications?customer_id=C1042`
- GET `http://localhost:8002/stores`
- GET `http://localhost:8002/stats`

Покупка на 2490 рублей начисляет 124 балла (5%, дробная часть отбрасывается).

## Архитектура RabbitMQ

- `loyalty` — durable direct exchange.
- `operations` — durable quorum queue, routing key `operation`.
- `loyalty.events` — durable fanout exchange.
- `notifier.events` и `analytics.events` — отдельные durable quorum queues.

Worker подтверждает входное сообщение после фиксации транзакции и подтверждённой публикации события.

## Важно

Данные notifier и analytics хранятся в памяти и теряются при перезапуске соответствующих контейнеров — так требует задание. PostgreSQL и RabbitMQ используют именованные тома.
