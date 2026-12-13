# ЭнергоСбыт — лабораторная работа № 2

Сервис хранит справочники, счета, показания и платежи в кластере ClickHouse 26.7.
У каждого из трёх шардов две реплики. Три узла Keeper координируют репликацию и DDL.
Показания и платежи поступают через Kafka в режиме KRaft.

## Запуск

Нужны Docker с Compose 2.20+ (поддержка `include`), GNU Make, Python 3.10+ и доступ
к сети при первой сборке. Приложение и продюсер запускаются в контейнерах.
На хосте используется стандартная библиотека Python. В Windows Makefile вызывает
`py -3`, в Linux — `python3`. Команды ниже выполняются в корне проекта.

Если в PowerShell команда `make` недоступна, можно установить GNU Make
локально и добавить его в путь текущего сеанса.

```powershell
py -3 -m pip install --target tmp/tools gnumake==4.4.1
$env:PATH = (Resolve-Path tmp/tools/bin).Path + ";" + $env:PATH
```

```sh
make run
make setup
curl http://localhost:8081/ping
make streamer-start
docker compose logs -f streamer
```

Строка `Delivered` в журнале означает, что брокер подтвердил все сообщения.
Дайте потребителям дочитать очередь. Панель Consumer lag должна показать нули.
Дашборд [«ЭнергоСбыт»](http://localhost:3000/d/energosbyt) и оба источника
данных загружаются автоматически. Для учебного стенда Grafana используются `admin` и `admin`.

| Сервис | Адрес на хосте |
| --- | --- |
| HTTP API | [localhost:8081](http://localhost:8081/ping) |
| ClickHouse, первая реплика первого шарда | [localhost:8123](http://localhost:8123/ping) по HTTP, `localhost:9000` по нативному протоколу |
| Kafka | `localhost:9092` |
| Kafka UI | [localhost:8080](http://localhost:8080) |
| Prometheus | [localhost:9090](http://localhost:9090/targets) |
| Grafana | [localhost:3000](http://localhost:3000) |

Параметры подключения заданы в [.env.local](.env.local). Порт `8080` занимает
Kafka UI, поэтому `APP_PORT=8081`. В сети Compose адрес брокера —
`energosbyt_kafka:9092`, ClickHouse доступен по именам `energosbyt_ch1` … `energosbyt_ch6`.
Пароли учебные, стенд предназначен для локального запуска.

Приложение, Grafana, команды настройки и запросы через именованный кластер
используют учётную запись `energosbyt` с паролем из `.env.local`.
Запросы вида `remote('energosbyt_ch2', energosbyt.fact_meter_readings)`
без явных учётных данных подключаются как `default`. Для этого пользователя
разрешены подключения без пароля только с `energosbyt_ch1` и только чтение
таблиц `fact_meter_readings` и `fact_payments`.

| Команда | Действие |
| --- | --- |
| `make run` | Собрать приложение, поднять 15 сервисов и дождаться готовности |
| `make schema` | Создать базу, 8 локальных таблиц и 8 Distributed-обёрток на каждом узле |
| `make kafka-schema` | Создать 6 топиков и 6 пар Kafka-таблиц и материализованных представлений, дождаться назначения партиций |
| `make gen` | Создать 6 CSV без заголовков в `data/` |
| `make load` | Заменить данные этих 6 таблиц и дождаться подтверждения от двух реплик |
| `make setup` | Последовательно выполнить `schema`, `kafka-schema`, `gen`, `load` |
| `make streamer-start` | Запустить в фоне один проход продюсера |
| `make streamer-stop` | Остановить продюсер, отправить накопленный пакет и дождаться нулевого отставания потребителей |
| `make teardown` | Остановить продюсер, удалить таблицы, их метаданные в Keeper, задания DDL, группы и топики лабораторной |
| `make stop` | Удалить контейнеры проекта с сохранением данных в `volume/` |

**Повторный запуск.** `make load` проверяет наличие CSV и перезаписывает
справочники, привязки и счета. Изменения пользователей и привязок через API
будут сброшены. Показания и платежи при этом сохраняются. Продюсер начинает
каждый проход с первого дня, повторная отправка удвоит платежи.
Для чистого прогона на работающем стенде выполните `make teardown`, `make setup`,
`make streamer-start`. Для завершения без сохранения учебных таблиц выполните
`make teardown` перед `make stop`. Данные в `volume/` и `data/` исключены из Git.

## Размещение и версии данных

[Топология](cluster/remote-servers.xml) задаёт `internal_replication=true`.
При записи через Distributed ClickHouse направляет блок на одну реплику
шарда, а локальный движок реплицирует его на вторую. Макросы `{shard}`
и `{replica}` задаются для каждого узла. В Keeper путь таблицы имеет вид
`/clickhouse/tables/{shard}/имя_таблицы`.

У таблиц фактов ключ `(realty_id - 1) % 3`, у справочников — `(id - 1) % 3`.
Последовательные идентификаторы распределяются равномерно, версии одного
ключа остаются вместе. Все интервалы единственного тарифа лежат на одном
шарде. Запросы сервиса идут через `*_dist`. Для выбора актуальной версии
используется `FINAL`, поэтому ждать фонового слияния не требуется.

| Локальная таблица | CSV-строк | Сортировка и партиционирование |
| --- | ---: | --- |
| `dim_realty` | 1 000 | По `id` для поиска объекта |
| `dim_gauges` | 1 100 | По `id` для проверки существования прибора |
| `dim_tariffs` | 2 | По `(id, valid_from)`, чтобы версии разных интервалов SCD 2 сохранялись |
| `dim_users` | 1 000 | По `id`, побеждает максимальный `updated_at` |
| `fact_gauge_bindings` | 1 200 | По `(realty_id, gauge_id)`, без партиций, чтобы отмена совпала с установкой той же версии |
| `fact_invoice` | 36 000 | По `(realty_id, deadline)` для связи с платежом, по месяцу `created_at` для отчёта о начислениях |
| `fact_meter_readings` | Kafka | По `(realty_id, reading_date)` для диапазона дат и корректировок, по месяцу `reading_date` |
| `fact_payments` | Kafka | По `(realty_id, created_at, invoice_deadline)` для истории объекта, по месяцу `invoice_deadline` для группировки оплат |

Справочники маленькие и не требуют партиций. [DDL](sql/schema.sql)
сохраняет типы колонок первой работы. Для привязок отмена имеет `sign = -1`
и исходную `version`, новая установка получает следующую версию. После `FINAL`
активны 1 000 привязок. Время указано в UTC, денежные суммы хранятся в копейках.

### Поток Kafka

[Продюсер](scripts/streamer.py) читает объекты и счета из CSV. За каждый день
с 1 ноября 2023 года по 31 октября 2026 года он передаёт накопительные показания.
У первых 100 объектов 1 ноября 2025 года меняется счётчик, накопление начинается
заново. Для 3 % показаний приходит исправление с большим `created_at`.
Счета рассчитываются из тех же дневных и ночных приращений. Тариф меняется
с 550/275 на 620/310 копеек за кВт·ч с 1 ноября 2025 года.

Продюсер чередует события двух потоков и отправляет их пакетами с компрессией LZ4.
Номер топика равен `(realty_id - 1) % 3 + 1`. В каждом топике одна партиция,
группа называется `clickhouse_` плюс имя топика. [Материализованные представления](sql/kafka.sql)
записывают строки в локальные таблицы. Вторая реплика получает их через репликацию.

| Шард | Читатель | Вторая реплика | Топики |
| --- | --- | --- | --- |
| 1 | `ch1` | `ch2` | `gauges_shard1`, `payments_shard1` |
| 2 | `ch3` | `ch4` | `gauges_shard2`, `payments_shard2` |
| 3 | `ch5` | `ch6` | `gauges_shard3`, `payments_shard3` |

## HTTP API

В [коллекции Postman](api/energosbyt.postman_collection.json) есть примеры запросов и ответов.

| Метод | Путь | Результат |
| --- | --- | --- |
| GET | `/ping` | 200 и пустое тело |
| GET | `/realty/{id}/readings?date_from=2026-10-01&date_to=2026-10-31` | Актуальные показания за период с обеими границами, по возрастанию даты |
| GET | `/realty/{id}/payments?limit=10&offset=0` | Платежи по убыванию `created_at` и общее число платежей объекта |
| GET | `/realty/{id}/invoices?limit=10&offset=0` | Счета с пагинацией |
| GET | `/realty/{id}` | Объект недвижимости |
| GET, PATCH | `/users/{id}` | Данные собственника, изменение ФИО и телефона |
| GET | `/tariffs?date=2026-10-27` | Тариф на дату, правая граница интервала исключена |
| POST | `/realty/{id}/gauges` | Замена прибора |

Показания и платежи принимаются только из Kafka. Для пагинации по умолчанию
`limit=10` и `offset=0`, оба параметра целые и неотрицательные. При `limit=0`
список пуст, `count` сохраняет общее число записей. Некорректные параметры
дают HTTP 400, неизвестный объект — 404 и `{"message":"Not found"}`.

### Изменение собственника

`PATCH` сохраняет исходный `created_at` и вставляет в `dim_users_dist` новую
версию с `updated_at = timestamp(user['updated_at'])`. В пределах одной секунды
версия увеличивается минимум на секунду. При изменении телефона его предыдущее
значение переходит в `phone_prev`. Повтор того же номера историю не сдвигает.
Приложение сериализует изменения внутри одного процесса.

```sh
curl -X PATCH http://localhost:8081/users/950 -H 'Content-Type: application/json' -d '{"fio":"New name","phone":"+79990000001"}'
curl -X PATCH http://localhost:8081/users/950 -H 'Content-Type: application/json' -d '{"phone":"+79990000002"}'
```

Все SQL-примеры можно выполнить в клиенте на `ch1`.

```sh
docker compose exec energosbyt_ch1 sh -c 'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database energosbyt'
```

```sql
SELECT fio, phone, phone_prev, created_at, updated_at
FROM dim_users_dist FINAL WHERE id = 950;

SELECT count() FROM dim_users_dist FINAL WHERE id = 950 AND fio = 'Owner 950';
```

После изменения видны `New name`, `+79990000002`, `+79990000001` и исходный
`created_at`. Второй запрос возвращает 0. До фонового слияния старые версии
могут оставаться на диске.

## Проверка потока и отказа реплики

Результаты ниже получены на Docker Desktop. Для ручной проверки используйте
свежий `make setup` до старта продюсера. Дождитесь записи сообщений в ClickHouse
после каждой отправки. Для SQL используйте консоль из предыдущего раздела.

### 1. Маршрутизация и репликация

```sh
echo '{"realty_id":1,"user_id":1,"tariff_id":1,"gauge_id":1001,"reading_date":"2026-10-01","day_kw":1250,"night_kw":300,"created_at":"2026-10-01 20:00:00"}' | docker compose exec -T energosbyt_kafka kafka-console-producer --bootstrap-server localhost:9092 --topic gauges_shard1
```

```sql
SELECT hostName(), day_kw, night_kw, created_at
FROM clusterAllReplicas('energosbyt', energosbyt.fact_meter_readings) FINAL
WHERE realty_id = 1 AND reading_date = '2026-10-01'
ORDER BY 1;
```

Получены ровно две строки, по одной на `energosbyt_ch1` и `energosbyt_ch2`.
На каждой реплике значения равны 1250 и 300.

### 2. Корректировка при отключённой реплике

```sh
docker compose stop energosbyt_ch2
echo '{"realty_id":1,"user_id":1,"tariff_id":1,"gauge_id":1001,"reading_date":"2026-10-01","day_kw":1251,"night_kw":301,"created_at":"2026-10-01 21:00:00"}' | docker compose exec -T energosbyt_kafka kafka-console-producer --bootstrap-server localhost:9092 --topic gauges_shard1
```

На `ch1` проверяем локальную таблицу, пока вторая реплика выключена.

```sql
SELECT hostName(), day_kw, night_kw, created_at
FROM fact_meter_readings FINAL
WHERE realty_id = 1 AND reading_date = '2026-10-01';
```

Получена одна строка со значениями 1251 и 301 за 21:00.
Для запуска существующего контейнера с ожиданием готовности использована команда

```sh
docker compose up -d --no-deps --no-recreate --wait energosbyt_ch2
```

После запуска повторный запрос из пункта 1 показал исправленные значения
на обеих репликах. Чтение через HTTP также вернуло ровно одну строку.

```sh
curl 'http://localhost:8081/realty/1/readings?date_from=2026-10-01&date_to=2026-10-01'
```

```json
{"readings":[{"reading_date":"2026-10-01","user_id":1,"tariff_id":1,"gauge_id":1001,"day_kw":1251,"night_kw":301}],"count":1}
```

### 3. Полный период и отставание потребителей

```sh
make teardown
make setup
make streamer-start
docker compose logs -f streamer
make streamer-stop
docker compose exec -T energosbyt_kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups
```

За 47,1 с продюсер передал 1 168 480 сообщений, из них 32 880 корректировок.
Во всех шести группах `CURRENT-OFFSET` совпал с `LOG-END-OFFSET`, `LAG=0`.

```sql
SELECT hostName(), count(), uniqExact(realty_id), uniqExact(toYYYYMM(reading_date))
FROM clusterAllReplicas('energosbyt', energosbyt.fact_meter_readings) FINAL
GROUP BY 1 ORDER BY 1;

SELECT hostName(), count(), sum(price)
FROM clusterAllReplicas('energosbyt', energosbyt.fact_payments)
GROUP BY 1 ORDER BY 1;
```

| Реплики | Объектов на каждой | Показаний на каждой | Платежей на каждой | Месяцев |
| --- | ---: | ---: | ---: | ---: |
| ch1, ch2 | 334 | 366 064 | 13 233 | 36 |
| ch3, ch4 | 333 | 364 968 | 13 182 | 36 |
| ch5, ch6 | 333 | 364 968 | 13 185 | 36 |

`SELECT count() FROM fact_meter_readings_dist FINAL` вернул 1 096 000.
В `system.replicas` на всех узлах суммарно 48 таблиц с обеими активными
репликами, очереди пусты.

### 4. Платежи и собираемость

```sh
curl 'http://localhost:8081/realty/1/payments?limit=1&offset=0'
```

Первый платёж в ответе — 79 360 копеек от 8 ноября 2026 года, `count=42`.

```sql
SELECT sum(price) AS charged, sum(day_kw + night_kw) AS consumption,
       (SELECT sum(price) FROM fact_payments_dist) AS paid,
       round(100 * paid / charged, 4) AS percent_paid
FROM fact_invoice_dist;

SELECT count() AS paid_bills, countIf(n = 1) AS single_payment,
       countIf(n = 2) AS split_payment, sum(n) AS payments
FROM (
    SELECT realty_id, invoice_deadline, count() AS n
    FROM fact_payments_dist GROUP BY realty_id, invoice_deadline
);
```

Из 36 000 счетов 25 200 оплачены одним платежом, 7 200 — двумя, 3 600
остались без оплаты. Начислено 5 183 890 800 копеек, поступило 4 665 445 150,
собираемость составила 89,9989 %. В таблице Grafana оплата относится к месяцу
выставления счёта. Платежи сначала суммируются по `(realty_id, invoice_deadline)`,
поэтому при двух платежах начисление учитывается один раз.

### 5. Потребление и мониторинг

[Дашборд](monitoring/grafana/dashboards/energosbyt.json) содержит шесть панелей.
Prometheus показал девять доступных узлов и нулевое отставание шести групп.
Четыре запроса ClickHouse проверены через API Grafana. Панель распределения
показала те же три счётчика, что и SQL выше. В панелях потребления и собираемости
получено по 36 строк, в рейтинге за октябрь 2026 года — 10 объектов.

Потребление считается по разности последних накопительных показаний текущего
и предыдущего месяцев отдельно для каждого объекта и прибора. Первое показание
на конец месяца считается от нуля. Сумма за 36 месяцев на панели составила
10 412 006 кВт·ч и совпала с `sum(day_kw + night_kw)` по счетам.

## Автоматические тесты

```sh
make test
# На свежем стенде после make setup, до запуска продюсера
INTEGRATION=1 make test
```

В PowerShell для интеграционных тестов задайте `$env:INTEGRATION='1'` перед
`make test`. Автономные тесты сверяют генерацию, версии и поток за весь период.
Интеграционные проверяют топологию, реплики, движки, загрузку, HTTP, Kafka
и доставку контрольных сообщений. Они изменяют данные объектов 900–903
и пользователя 950, поэтому перед новым прогоном нужны `make teardown` и `make setup`.

После очистки в Keeper остаётся пустая служебная очередь DDL с её счётчиком
и открытые сеансы кластера. Узлы реплицируемых таблиц и задания `query-*`
удаляются. На Windows Docker Desktop может запретить Kafka переименовать
открытый каталог раздела при удалении топика. При подтверждённой ошибке
`AccessDeniedException` и остановленном брокере `make teardown` очищает
оставшиеся каталоги удалённых учебных разделов, запускает брокер и повторно
проверяет список топиков.
