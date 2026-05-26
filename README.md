# Message Broker

**Курсовая работа по дисциплине «Методы и технологии программирования»**  
Вариант 41 — Распределённая система обмена сообщениями

Упрощённый аналог RabbitMQ/NATS: point-to-point очереди и pub/sub топики с гарантией доставки at-least-once.

## Возможности

- **Очереди (Queue)** — point-to-point, round-robin между потребителями
- **Топики (Topic)** — fanout всем подписчикам, wildcard-матчинг (`*` один сегмент, `#` любое число)
- **ACK-механизм** — неподтверждённые сообщения повторно доставляются по таймауту
- **WAL** — восстановление неподтверждённых сообщений после рестарта
- **gRPC API** — 7 методов, server-side streaming для Subscribe
- **HTTP мониторинг** — `/health`, `/metrics`, `/queues`, `/topics`
- **Веб-дашборд** — `http://localhost:8080`, автообновление каждые 2 секунды

## Стек

| Компонент | Технология |
|---|---|
| Язык | Go 1.22+ |
| Транспорт | gRPC + Protocol Buffers 3 |
| Персистентность | WAL (собственная реализация) |
| Контейнеризация | Docker multi-stage, Docker Compose |
| Тесты | go test -race, bufconn, httptest |
| Анализ | staticcheck (0 замечаний) |

## Структура

```
message-broker/
├── cmd/broker/          # Точка входа (флаги: -wal, -grpc, -http)
├── internal/
│   ├── model/           # Тип Message, DestType
│   ├── storage/         # WAL — запись и восстановление
│   ├── queue/           # Очереди, round-robin, ACK, retry
│   ├── pubsub/          # Топики, fanout, wildcard
│   ├── broker/          # Маршрутизатор queue/topic
│   ├── grpcserver/      # gRPC-сервер
│   └── httpserver/      # HTTP мониторинг
├── proto/               # broker.proto + сгенерированный код
├── web/static/          # Веб-дашборд (index.html)
├── Dockerfile
├── docker-compose.yml
└── Makefile
```

## Быстрый старт

```bash
# Docker
docker compose up --build

# Локально
go run ./cmd/broker -wal broker.wal -grpc :50051 -http :8080
```

- gRPC: `localhost:50051`
- Дашборд: `http://localhost:8080`

## Команды

```bash
make build       # Сборка бинарника
make run         # Запуск локально
make test        # Тесты с race detector
make bench       # Бенчмарки производительности
make coverage    # Покрытие кода (HTML-отчёт)
make proto       # Регенерация gRPC-кода из .proto
make sast        # Статический анализ (staticcheck)
make sca         # Анализ уязвимостей зависимостей (govulncheck)
make security    # SAST + SCA
make docker-up   # docker compose up --build
make docker-down # docker compose down
```

## Тестирование

```bash
go test -race ./...
```

| Пакет | Покрытие |
|---|---|
| internal/broker | 96.3% |
| internal/httpserver | 100.0% |
| internal/storage | 85.7% |
| internal/pubsub | 77.8% |
| internal/grpcserver | 76.7% |
| internal/queue | 75.0% |
| **Итого** | **80.6%** |

## Производительность

Бенчмарки (`make bench`, Apple M1, одно ядро):

| Операция | ns/op | Пропускная способность |
|---|---|---|
| Publish (очередь + потребитель) | 6076 | ~165 000 сообщ/с |
| WAL WritePublish | 3658 | ~273 000 записей/с |
| Fanout, 1 подписчик | 8834 | ~113 000 сообщ/с |
| Fanout, 100 подписчиков | 28176 | ~35 000 сообщ/с (×100 доставок) |

Заявленное НФТ «≥10 000 сообщ/с» выполнено с 16-кратным запасом.

## Безопасность

```bash
make security   # SAST (staticcheck) + SCA (govulncheck)
```

- **SAST** (staticcheck): 0 замечаний
- **SCA** (govulncheck): 0 уязвимостей в коде (toolchain go1.26.3)

## gRPC API

```protobuf
service MessageBrokerService {
  rpc CreateQueue  (CreateQueueRequest)  returns (CreateQueueResponse);
  rpc CreateTopic  (CreateTopicRequest)  returns (CreateTopicResponse);
  rpc Publish      (PublishRequest)      returns (PublishResponse);
  rpc Subscribe    (SubscribeRequest)    returns (stream DeliveredMessage);
  rpc Acknowledge  (AckRequest)          returns (AckResponse);
  rpc ListQueues   (ListQueuesRequest)   returns (ListQueuesResponse);
  rpc GetStats     (GetStatsRequest)     returns (GetStatsResponse);
}
```

## Wildcard топики

| Паттерн | Совпадает | Не совпадает |
|---|---|---|
| `orders.*` | `orders.new`, `orders.cancel` | `orders.new.urgent` |
| `logs.#` | `logs`, `logs.error`, `logs.db.slow` | — |
| `*.created` | `user.created`, `order.created` | `user.profile.created` |
