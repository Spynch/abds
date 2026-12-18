CREATE TABLE IF NOT EXISTS ${database}.kafka_gauge_readings_shard${shard}
AS ${database}.fact_meter_readings
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'energosbyt_kafka:9092',
    kafka_topic_list = 'gauges_shard${shard}',
    kafka_group_name = 'clickhouse_gauges_shard${shard}',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_max_block_size = 16384,
    kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS ${database}.mv_kafka_to_meter_readings_shard${shard}
TO ${database}.fact_meter_readings AS
SELECT realty_id, user_id, tariff_id, gauge_id, reading_date, day_kw, night_kw, created_at
FROM ${database}.kafka_gauge_readings_shard${shard};

CREATE TABLE IF NOT EXISTS ${database}.kafka_payments_shard${shard}
AS ${database}.fact_payments
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'energosbyt_kafka:9092',
    kafka_topic_list = 'payments_shard${shard}',
    kafka_group_name = 'clickhouse_payments_shard${shard}',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_max_block_size = 16384,
    kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS ${database}.mv_kafka_to_payments_shard${shard}
TO ${database}.fact_payments AS
SELECT realty_id, user_id, price, invoice_deadline, created_at
FROM ${database}.kafka_payments_shard${shard};
