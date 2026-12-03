# Smart Warehouse

Учебный проект: Kafka + Cassandra + Schema Registry + Prometheus + Grafana. Python, один последовательный consumer, один partition Kafka. Нет дополнительных API-фреймворков и ORM.

## Запуск

```bash
docker compose up --build -d
docker compose logs -f consumer
```

Для трёх Cassandra, Kafka и мониторинга желательно выделить Docker не менее 8 ГБ RAM. Первый запуск Cassandra занимает несколько минут. В старом Compose команда `docker-compose` эквивалентна `docker compose`.

Проверить готовность:

```bash
curl http://localhost:8000/health
docker exec cassandra-1 nodetool status
```

Дождитесь HTTP 200 и трёх нод UN. Миграции и регистрация схем выполняются автоматически.

## Автоматические сценарии

```bash
docker compose exec consumer python demo.py
```

Проверяются все 8 типов событий, дубли, три таблицы, устаревшие события, DLQ, совместимость схем. У каждого запуска уникальные SKU, поэтому можно повторять.

## Ручная отправка событий

```bash
docker compose exec consumer python producer.py '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":200}'
docker compose exec consumer python producer.py '{"event_type":"PRODUCT_RESERVED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":30}'
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-006';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-006';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A';"
```

Пример неверного события:

```bash
docker compose exec consumer python producer.py '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":-5}'
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000
```

## Отказ одной ноды

На чистой базе выполните приёмку 200 единиц SKU-006 (без резервирования из предыдущего примера), затем:

```bash
docker stop cassandra-2
docker compose exec consumer python producer.py '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":50}'
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-006';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY ONE; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-006';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY ALL; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-006';"
docker start cassandra-2
docker exec cassandra-1 nodetool status
```

Ожидается 150 доступных единиц. ONE требует одну реплику, QUORUM — две, ALL — три (при остановленной ноде недоступен). При RF=3 используем R=W=2, чтобы кворумы пересекались. ONE быстрее, но может прочитать устаревшую копию.

## Мониторинг

- http://localhost:8000/health — готовность Kafka и Cassandra.
- http://localhost:8000/metrics — метрики consumer.
- http://localhost:3000/d/warehouse — Grafana, три панели.
- http://localhost:9090/alerts — Prometheus alert при lag > 5 в течение 10 секунд.

```bash
docker compose stop consumer
docker compose run --rm --no-deps consumer python producer.py '[{"event_type":"PRODUCT_RECEIVED","product_id":"LAG","zone_id":"A","quantity":1},{"event_type":"PRODUCT_RECEIVED","product_id":"LAG","zone_id":"B","quantity":1},{"event_type":"PRODUCT_RECEIVED","product_id":"LAG","zone_id":"C","quantity":1},{"event_type":"PRODUCT_RECEIVED","product_id":"LAG","zone_id":"D","quantity":1},{"event_type":"PRODUCT_RECEIVED","product_id":"LAG","zone_id":"E","quantity":1},{"event_type":"PRODUCT_RECEIVED","product_id":"LAG","zone_id":"F","quantity":1},{"event_type":"PRODUCT_RECEIVED","product_id":"LAG","zone_id":"G","quantity":1}]'
```

Через 20–30 секунд проверить график и алерт. Затем `docker compose start consumer`. Отдельный monitor запрашивает committed offset группы и latest offset Kafka даже при выключенном consumer; разница — lag. Monitor не подписывается на топик и не участвует в обработке.

## Schema evolution

```bash
docker compose exec consumer python producer.py --version 1 '{"event_type":"PRODUCT_RECEIVED","product_id":"V1","zone_id":"A","quantity":10}'
docker compose exec consumer python producer.py --version 2 '{"event_type":"PRODUCT_RECEIVED","product_id":"V2","zone_id":"A","quantity":10,"supplier_id":"SUP-001"}'
curl http://localhost:8081/subjects/warehouse-events-value/versions
docker exec cassandra-1 cqlsh -e "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id IN ('V1','V2');"
```

Используется единая Avro-схема WarehouseEvent для восьми типов. V2 добавляет nullable supplier_id с default null. Стратегия BACKWARD: новый reader может читать старые данные. Wire format: magic byte, 4-byte schema ID, Avro payload. Consumer получает writer schema по ID и явно различает V1/V2. Для новой версии создать avsc на основе предыдущей, добавить поля с default, расширить миграцию Cassandra и decoder, зарегистрировать схему через POST `/subjects/warehouse-events-value/versions`; старые схемы не удалять.

## Критерии

| Балл | Реализация |
|---|---|
| 1 | Consumer group, ручной синхронный commit после записи или подтверждённой DLQ |
| 2 | Три query-oriented таблицы, без JOIN |
| 3 | Все восемь операций |
| 4 | processed_events по event_id в одном batch с состоянием |
| 5 | LOGGED BATCH для всех изменений и маркера обработки |
| 6 | timestamp последнего события по товару/заказу |
| 7 | DLQ с исходным событием, причиной и метаданными |
| 8 | Три Cassandra, NetworkTopologyStrategy, RF=3, QUORUM |
| 9 | Health, четыре метрики, Grafana, alert и отдельный lag monitor |
| 10 | Avro V1/V2, Schema Registry, supplier_id |

## Модель данных и ограничения

`inventory_by_product_zone`: partition key product_id, clustering key zone_id — поиск товара по зоне и всех его зон. `inventory_by_zone`: partition key zone_id, clustering key product_id — все товары зоны. `inventory_by_product`: partition key product_id — готовая сумма по всем зонам. `orders`: order_id — статус и позиции. `processed_events`: event_id — дедупликация и аудит версии supplier_id.

Состояние читается и изменяется последовательно одним consumer; масштабирование параллельными writers не предусмотрено. Logged batch гарантирует eventual atomicity доставки мутаций, но не изоляцию чтения между разными партициями. При неоднозначном сетевом сбое Cassandra возможна временная частичная видимость batch; это не полноценная ACID-транзакция. При временной недоступности инфраструктуры consumer повторяет обработку без commit, при невалидных данных отправляет в DLQ и продолжает. Timestamp сравнивается по товару целиком: старые события игнорируются согласно условию, в том числе при затрагивании разных зон. Многотоварный заказ отклоняется целиком как stale, если хотя бы один товар уже имеет более новую отметку. Зоны представлены идентификаторами; ограничения вместимости не заданы критериями, поэтому не моделируются отдельно.

## Остановка

```bash
docker compose down
```

Полное удаление данных для повторной демонстрации: `docker compose down -v`.
