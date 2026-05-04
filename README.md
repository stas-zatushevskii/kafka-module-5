# Kafka Module 5

Тренировочный стенд для практической работы по безопасности Apache Kafka:

- кластер из 3 брокеров;
- шифрованное SSL-соединение между брокерами и клиентами;
- клиентская аутентификация по сертификатам;
- ACL для разграничения доступа к `topic-1` и `topic-2`.

## Структура

- `docker-compose.yml` — Zookeeper, 3 брокера Kafka и `kafka-init`;
- `config/brokers/*.env` — конфигурация брокеров;
- `config/clients/admin.properties` — admin SSL config для Kafka CLI;
- `scripts/generate-certs.sh` — генерация CA, broker/client certs, keystore и truststore;
- `scripts/init-kafka.sh` — создание топиков и ACL;
- `certs/` — сгенерированные сертификаты и хранилища;
- `producer/main.go` — SSL producer;
- `consumer/main.go` — SSL consumer.

## Запуск

Сгенерировать сертификаты:

```bash
./scripts/generate-certs.sh
```

Поднять кластер:

```bash
docker compose up -d
```

Проверить состояние:

```bash
docker compose ps -a
docker compose logs --tail=200 kafka-init
```

## Проверка доступа

Запись в `topic-1`:

```bash
go run ./producer
```

Чтение из `topic-1`:

```bash
go run ./consumer
```

Запись в `topic-2`:

```bash
TOPIC=topic-2 go run ./producer
```

Чтение из `topic-2` должно завершиться ошибкой авторизации:

```bash
TOPIC=topic-2 go run ./consumer
```
