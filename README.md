# Kafka Order Events Demo (Node.js + TypeScript)

A small event-driven order system built to learn Apache Kafka hands-on. An Express API publishes `order.created` events, and independent consumer services process them.

It covers producers and consumers, partitions and keys, consumer groups, rebalancing, retries, a Dead Letter Queue (DLQ) and an idempotent consumer backed by MongoDB.

## Architecture

```
POST /orders
     |
     v
 Order API (producer)
     |
     v
 Kafka topic: order.created (3 partitions)
     |
     +--> email-service ------> MongoDB (processed_events)
     |         |
     |         +--(3 failed attempts)--> order.created.dlq
     |
     +--> inventory-service
```

## Tech stack

- Node.js and TypeScript, run with `tsx`
- Express
- Apache Kafka 4.3.1 (KRaft mode, no ZooKeeper)
- [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript)
- MongoDB 8
- Docker Compose

## Project structure

```
.
├── docker-compose.yml          # Kafka and MongoDB
├── package.json
└── src
    ├── kafka.ts                # Kafka client and topic names
    ├── setup.ts                # Creates the topics
    ├── api.ts                  # Order API (producer)
    ├── email-consumer.ts       # Retry, DLQ and idempotency
    ├── inventory-consumer.ts   # Second consumer group
    └── db.ts                   # Processed-event store
```

## Prerequisites

- A current Node.js LTS release
- Docker Desktop
- Free ports: `3000` (API), `9092` (Kafka), `27018` (MongoDB)

## Getting started

### 1. Install dependencies

```bash
npm install
```

### 2. Start Kafka and MongoDB

```bash
docker compose up -d
docker compose ps
```

### 3. Create the topics

```bash
npx tsx src/setup.ts
```

| Topic | Partitions | Purpose |
|---|---|---|
| `order.created` | 3 | New orders |
| `order.created.dlq` | 1 | Orders the email service could not process |

### 4. Run the services

Use a separate terminal for each:

```bash
npx tsx src/api.ts
```

```bash
npx tsx src/email-consumer.ts
```

```bash
npx tsx src/inventory-consumer.ts
```

### 5. Create an order

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"userId":"u1","amount":500}'; echo
```

The API replies with `202 Accepted` and the order. Both consumers log that they processed it. The email is simulated with a console log.

## Things to try

### Load sharing between consumers

Start a second `email-consumer.ts` in another terminal. The two share the three partitions. Then send several orders:

```bash
for i in 1 2 3 4 5 6 7 8 9; do
  curl -s -X POST http://localhost:3000/orders \
    -H "Content-Type: application/json" \
    -d "{\"userId\":\"u$i\",\"amount\":500}"
  echo
done
```

Messages with the same `userId` (the message key) go to the same partition. Stop one consumer and the other takes over its partitions.

### Retry and Dead Letter Queue

An order with `userId` set to `fail` simulates an email provider outage:

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"userId":"fail","amount":500}'; echo
```

The consumer tries three times, then sends the order to the DLQ. Read the DLQ (exit with `Ctrl + C`):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order.created.dlq --from-beginning
```

### Check consumer lag

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group email-service
```

`LAG` is the number of messages the group has not yet committed.

### Test idempotency by replaying messages

1. Stop **all** email consumers.
2. Wait until the group state is `Empty`:

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:9092 \
     --describe --group email-service --state
   ```

3. Move the group back to the first message:

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:9092 --group email-service \
     --topic order.created --reset-offsets --to-earliest --execute
   ```

4. Start the email consumer again. Orders it already handled are logged as `Duplicate skipped`.

### Inspect the processed events

In MongoDB Compass, connect to `mongodb://localhost:27018` and open `kafka_demo` > `processed_events`. Or use the shell:

```bash
docker compose exec mongo mongosh kafka_demo \
  --eval "db.processed_events.find().limit(5)"
```

## Stopping

```bash
docker compose stop      # keeps the data
docker compose down      # removes the containers
```

No named volumes are configured, so do not rely on the data surviving once the containers are removed.

## Known limitations

This is a learning project, not production code.

- Duplicates are reduced but not fully prevented. A crash between sending the email and saving the record, or two consumers handling the same message at once, can still send it twice.
- Only the email service is idempotent. The inventory service is not.
- The API does not validate the request body.
- Invalid JSON in a message is not routed to the DLQ.
- There is no graceful shutdown.
- Nothing consumes the DLQ yet.
- A single broker is used, with no replication, TLS or authentication.

## Next steps

- [ ] Outbox pattern
- [ ] Request validation
- [ ] Graceful shutdown
- [ ] DLQ reprocessing
- [ ] Tests
