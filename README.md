# StayFlow - бронирование номеров в отелях

Главная задача проекта - не допустить повторного бронирования при высокой загруженности,
сохраняя согласованность сервисов за счёт связи через Kafka.

![Архитектура](docs/architecture.png)

## Запуск

```bash
docker compose up -d --build
docker compose ps
```

| Что | Адрес |
|---|---|
| Сайт | http://localhost:8080 |
| Kafka UI | http://localhost:8081 |
| Swagger | http://localhost:8080/api/booking/docs |
| PostgreSQL primary / replica / payments | `localhost:15432` / `15433` / `15434` |
| MongoDB | `localhost:27027` |

Проверки:

```bash
docker compose exec -T booking-service python - < scripts/smoke_test.py
python scripts/race_test.py
```

Сброс данных: `docker compose down -v`.

## Компоненты

| Компонент | Технология | Что делает |
|---|---|---|
| booking-service | FastAPI, asyncpg | поиск, бронь, отмена, отправка событий |
| payment-service | FastAPI, asyncpg | оплата и возврат |
| notification-service | FastAPI, MongoDB | уведомления и история брони |
| pg-primary + pg-replica | PostgreSQL 16 | основная БД и реплика для чтения |
| pg-payments | PostgreSQL 16 | своя БД платёжного сервиса |
| mongo | MongoDB 7 | уведомления |
| kafka1..3 | Kafka 3.9 | события, 3 копии каждого сообщения |
| gateway | Nginx | сайт и прокси к API |

## Как проходит бронирование

```
POST /reservations → booking-service, одна транзакция:
    SELECT … FROM room_inventory … FOR UPDATE   -- блокируем ночи
    UPDATE reserved_rooms += 1
    INSERT reservations (PENDING)
    INSERT outbox (RESERVATION_CREATED)

outbox → Kafka → payment-service списывает деньги → PAYMENT_SUCCEEDED / FAILED
booking-service:
    SUCCEEDED → CONFIRMED
    FAILED    → CANCELLED, номер возвращается
    не оплачено за 2 минуты → EXPIRED, номер возвращается
    оплата пришла после EXPIRED → возврат денег
```

