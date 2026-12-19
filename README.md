# Проект 7. Аналитика заказов в реальном времени

```text
cities [city → название] → GlobalKTable
                             ↓
orders [city] → обогащение справочником → окна по городу → analytics.orders_per_city
                    ↓
               repartition [order_id] ┐
                                      ├→ потоковый join → analytics.cancelled_after_payment
            cancellations [order_id] ┘
```

Выбран Kafka Streams. Окна, соединение и локальное состояние обслуживает одно Java-приложение. Kafka хранит входные данные, выходные витрины и журналы восстановления.

## Запуск

Нужны Docker Compose v2 и Bash. Скрипт создаёт отдельный стенд, запускает приложение, генерирует события и проверяет результаты чтением выходных топиков с `read_committed`.

```bash
git clone https://github.com/aveli-bit/kafka-streams-analytics.git
cd kafka-streams-analytics
bash experiment.sh
```

Этот сценарий и восстановление с пустым локальным каталогом прошли на Linux. [Успешный прогон Docker Compose в GitHub Actions](https://github.com/aveli-bit/kafka-streams-analytics/actions/runs/50523078112)

Те же шаги вручную на свежем Compose-проекте:

```bash
export COMPOSE_PROJECT_NAME=kafka-analytics-manual
docker compose up -d --build streams
docker compose run --rm -T --no-deps generator
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic analytics.orders_per_city \
  --from-beginning --isolation-level read_committed --property print.key=true
```

Имя проекта для удаления томов печатается в выводе скрипта. После ручного запуска команда `docker compose down -v` удаляет данные текущего экспериментального стенда. Для повторной генерации нужен чистый стенд.

## События и окна

`orders` имеет ключ `city`, например `MOW`. В JSON передаются `order_id`, `amount` в копейках, `created_at` и `paid_at` (время оплаты либо `null`). В `cancellations` ключ равен `order_id`, в значении есть `order_id` и `cancelled_at`. Справочник `cities` хранит по коду название города. При отсутствии записи справочника в витрину передаётся сам код.

Экстракторы используют `created_at` и `cancelled_at` из сообщения как event time. Kafka timestamp отправки для расчёта окон не используется. [Код топологии](src/main/java/lab/Analytics.java)

| Тип окна | Длина | Шаг | Что измеряет |
|---|---:|---:|---|
| `tumbling_1m` | 1 мин | 1 мин | Заказы за конкретную календарную минуту. Минуты не перекрываются. |
| `hopping_10m` | 10 мин | 1 мин | Сумму, число заказов и средний чек за последние 10 минут с пересчётом по минутной сетке. Один заказ входит в 10 перекрывающихся окон. |

Границы окон включают начало и исключают конец. Оба окна считают все поступившие заказы, а отмены отмечаются в отдельной витрине. Ключ выходной строки — `тип|код_города|начало_UTC`. Значение содержит название города, границы окна, `count`, `sum` и `average`. Среднее округляется до сотых долей копейки. `analytics.orders_per_city` хранит обновления. В потребителе можно делать upsert по ключу, чтобы показывать последнюю версию каждой строки. [Окна Kafka Streams](https://kafka.apache.org/39/javadoc/org/apache/kafka/streams/kstream/TimeWindows.html)

Фактические строки из прогона Kafka 3.9.2, время UTC, суммы в копейках:

| Окно | Город | Интервал | Заказов | Сумма | Средний чек |
|---|---|---|---:|---:|---:|
| Tumbling | Москва | 18:00–18:01 | 3 | 33 000 | 11 000 |
| Tumbling | Санкт-Петербург | 18:01–18:02 | 1 | 9 000 | 9 000 |
| Hopping | Москва | 17:53–18:03 | 4 | 38 000 | 9 500 |
| Hopping | Санкт-Петербург | 17:53–18:03 | 1 | 9 000 | 9 000 |

Пример строки для ключа `hopping_10m|MOW|2026-12-19T17:53:00Z`:

```json
{"type":"hopping_10m","city":"MOW","city_name":"Москва","window_start":"2026-12-19T17:53:00Z","window_end":"2026-12-19T18:03:00Z","count":4,"sum":38000,"average":9500.00}
```

## Join оплаты и отмены

Перед соединением заказы перекладываются из ключа `city` в `order_id` через внутренний repartition-топик. Оба потока соединяются по `order_id` в пределах 5 минут между их event time, с grace 2 минуты. После соединения остаются пары, где указан `paid_at` и `cancelled_at >= paid_at`. Результат с ключом `order_id` записывается в `analytics.cancelled_after_payment`.

Генератор сперва отправляет отмену `m-1` и ждёт, пока Streams зафиксирует её оффсет. Только потом он отправляет заказ `m-1`. Отмена прибывает в Kafka первой, но по event time произошла после оплаты. Оконное хранилище удерживает отмену, и последующее поступление заказа даёт пару. Отмена `missing` без заказа остаётся без результата. [JoinWindows](https://kafka.apache.org/39/javadoc/org/apache/kafka/streams/kstream/JoinWindows.html)

```text
before_order cancellation_consumed id=m-1 input_offset=0
join key=m-1 value={"order_id":"m-1","city":"MOW","city_name":"Москва","paid_at":"2026-12-19T18:00:40Z","cancelled_at":"2026-12-19T18:02:30Z","status":"cancelled_after_payment"}
join key=m-2 value={"order_id":"m-2","city":"MOW","city_name":"Москва","paid_at":"2026-12-19T18:00:52Z","cancelled_at":"2026-12-19T18:02:50Z","status":"cancelled_after_payment"}
join unmatched=missing output_rows=0
```

## Grace period

Stream time оператора движется за максимальным event time входных записей. Grace 2 минуты добавляется к **концу окна**. Поэтому одна и та же задержанная запись может быть принята в более поздние перекрывающиеся окна и отброшена в уже закрытых.

В опыте `late-ok` имеет event time **+50 с** и приходит после **+130 с**. Минутное окно закрывается в **+180 с**, поэтому заказ увеличивает результат. Затем событие `advance` продвигает stream time до **+15 мин**. Для `late-drop` с event time **+55 с** последнее подходящее десятиминутное окно закрывается в **+12 мин** с учётом grace. Скрипт ждёт сохранения входного оффсета и проверяет отсутствие обновлений во всей витрине, включая минутные окна.

```text
late_allowed id=late-ok event_time=2026-12-19T18:00:50Z order_stream_time=2026-12-19T18:02:10Z
late_rejected id=late-drop event_time=2026-12-19T18:00:55Z order_stream_time=2026-12-19T18:15:00Z latest_window_close=2026-12-19T18:12:00Z input_offset=6 view_updates=0
window_and_join_checks=passed
```

## State store и восстановление

- `tumbling_1m-store` и `hopping_10m-store` хранят по городу и началу окна счётчик, сумму и последнее название города. Среднее рассчитывается из суммы и счётчика.
- Хранилища join `order-cancellation` удерживают события обеих сторон по `order_id` и времени. Справочник `city-directory` восстанавливается чтением топика `cities`.
- Kafka Streams сохраняет локальное состояние в RocksDB под `STATE_DIR` и пишет изменения оконных хранилищ в changelog-топики. Если локальный каталог потерян, тот же `application.id=orders-realtime` восстанавливает состояние из журналов и продолжает с сохранённых оффсетов. В режиме `exactly_once_v2` Streams транзакционно фиксирует оффсеты, выходные записи и обновления changelog. [Архитектура Kafka Streams](https://kafka.apache.org/39/streams/architecture/)
- На одном инстансе standby-реплик нет. При нескольких инстансах `num.standby.replicas=1` позволяет держать копию состояния на другом инстансе и ускоряет восстановление. Локальный тест проверяет восстановление даже при пустом каталоге.

При локальном запуске на чистом брокере Kafka с Java 21 и Maven:

```bash
mvn -B package dependency:copy-dependencies
BOOTSTRAP_SERVERS=localhost:9092 java -cp 'target/classes:target/dependency/*' lab.Main local
```

В PowerShell задайте `$env:BOOTSTRAP_SERVERS='localhost:9092'` и используйте `;` как разделитель classpath. Режим `local` останавливает Streams, запускает его с тем же `application.id` и новым пустым каталогом со state store и отправляет ещё один заказ в уже начатую минуту.

```text
restart same_application_id=true local_state_initially_empty=true
restored_after_empty_state {"type":"tumbling_1m","city":"MOW","city_name":"Москва","window_start":"2026-12-19T18:15:00Z","window_end":"2026-12-19T18:16:00Z","count":2,"sum":300,"average":150.00}
recovery_check=passed
```

До перезапуска в этой минуте уже был заказ на 100 копеек. После восстановления заказ на 200 копеек увеличил агрегат до двух заказов и 300 копеек.
