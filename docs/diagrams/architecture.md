# Диаграммы архитектуры

## Компонентная диаграмма (C4 — Container level)

```mermaid
graph TB
    subgraph Clients["Клиенты (Go gRPC)"]
        P[Производитель]
        C[Потребитель]
        M[Мониторинг-клиент]
    end

    subgraph Broker["message-broker (Go binary)"]
        GRPC[gRPC Server\n:50051]
        HTTP[HTTP + WebSocket\n:8080]
        CORE[Broker Core\nМаршрутизация]
        QM[Queue Manager\nPoint-to-point]
        PS[PubSub Manager\nTopics]
        WAL[WAL Storage\nПерсистентность]
    end

    P  -->|Publish / CreateQueue / CreateTopic| GRPC
    C  -->|Subscribe / Acknowledge| GRPC
    M  -->|GET /metrics, WS /ws| HTTP

    GRPC --> CORE
    HTTP --> CORE

    CORE --> QM
    CORE --> PS

    QM  --> WAL
    PS  --> WAL

    QM  -->|stream DeliveredMessage| GRPC
    PS  -->|stream DeliveredMessage| GRPC
```

## Sequence: Publish → Queue → ACK

```mermaid
sequenceDiagram
    participant P  as Производитель
    participant G  as gRPC Server
    participant B  as Broker Core
    participant Q  as Queue Manager
    participant W  as WAL Storage
    participant C  as Потребитель

    P->>G: Publish(queue, payload)
    G->>B: Route(message)
    B->>Q: Enqueue(message)
    Q->>W: Write(message)
    W-->>Q: written(msg_id)
    Q-->>G: PublishResponse(msg_id)
    G-->>P: msg_id

    Note over Q,C: Доставка (асинхронно)
    Q->>G: stream DeliveredMessage(msg_id, payload)
    G->>C: DeliveredMessage

    C->>G: Acknowledge(msg_id)
    G->>Q: Acknowledge(msg_id)
    Q->>W: MarkDelivered(msg_id)
    W-->>Q: ok
    Q-->>G: AckResponse(ok=true)
    G-->>C: AckResponse
```

## Sequence: Publish → Topic (Pub/Sub)

```mermaid
sequenceDiagram
    participant P   as Производитель
    participant G   as gRPC Server
    participant B   as Broker Core
    participant PS  as PubSub Manager
    participant W   as WAL Storage
    participant C1  as Подписчик 1
    participant C2  as Подписчик 2

    P->>G: Publish(topic, payload)
    G->>B: Route(message)
    B->>PS: Publish(topic, message)
    PS->>W: Write(message)
    W-->>PS: written(msg_id)
    PS-->>G: PublishResponse(msg_id)
    G-->>P: msg_id

    par Fanout ко всем подписчикам
        PS->>G: stream DeliveredMessage → C1
        G->>C1: DeliveredMessage
    and
        PS->>G: stream DeliveredMessage → C2
        G->>C2: DeliveredMessage
    end
```

## Sequence: Retry при отсутствии ACK

```mermaid
sequenceDiagram
    participant Q  as Queue Manager
    participant G  as gRPC Server
    participant C  as Потребитель
    participant T  as ACK Timer

    Q->>G: Deliver(msg_id)
    G->>C: DeliveredMessage
    Note over T: Запущен таймер (default: 30s)
    T--xC: ACK не получен
    T->>Q: Timeout(msg_id)
    Q->>Q: increment delivery_attempt
    Q->>G: Re-deliver(msg_id, attempt=2)
    G->>C: DeliveredMessage(attempt=2)
    C->>G: Acknowledge(msg_id)
    G->>Q: Acknowledge(msg_id)
```
```
