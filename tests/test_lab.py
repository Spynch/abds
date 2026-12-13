"""Run with INTEGRATION=1 after a fresh setup, before starting the streamer."""
import json
import os
import time
import unittest
from datetime import datetime
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app.db import Database, configure
from app.server import ApiError, Handler, day, parameter, timestamp, uint
from scripts.manage import compose_exec, kafka

HOSTS = [f'energosbyt_ch{i}' for i in range(1, 7)]


class ValidationTests(unittest.TestCase):
    """Check data types, calendar boundaries and monotonic row versions."""

    def test_unsigned_integer(self):
        for value in (True, -1, 1.5, '1', None, 2**32):
            with self.subTest(value=value), self.assertRaises(ApiError):
                uint(value, 'day_kw', 32)
        self.assertEqual(uint(0, 'day_kw', 32), 0)

    def test_strict_dates(self):
        self.assertEqual(day('2024-02-29', 'date'), '2024-02-29')
        for value in ('2023-02-29', '2026-2-01', '20261001', '', None):
            with self.subTest(value=value), self.assertRaises(ApiError):
                day(value, 'date')

    def test_monotonic_version(self):
        self.assertGreater(datetime.fromisoformat(timestamp('2090-01-01 00:00:00')),
                           datetime(2090, 1, 1))

    def test_pagination_parameter(self):
        self.assertEqual(parameter('0', 'offset'), 0)
        self.assertEqual(parameter(str(2**64 - 1), 'limit'), 2**64 - 1)
        for value in ('-1', '1.5', '', 'abc', str(2**64), '9' * 5000):
            with self.subTest(value=value[:25]):
                with self.assertRaises(ApiError) as caught:
                    parameter(value, 'limit')
                self.assertEqual(caught.exception.status, 400)

    def test_patch_inserts_new_version(self):
        user = dict(id=950, fio='Owner', phone='123', phone_prev='122',
                    created_at='2023-11-01 00:00:00', updated_at='2090-01-01 00:00:00')
        handler = Handler.__new__(Handler)
        handler.command, handler.path = 'PATCH', '/users/950'
        handler.body = Mock(return_value={'fio': 'New name', 'phone': '124'})
        handler.db = Mock(spec=Database)
        handler.db.rows.return_value = [user.copy()]
        self.assertEqual(handler.route(), (204, None))
        handler.db.execute.assert_not_called()
        handler.db.insert.assert_called_once_with('dim_users_dist', [
            dict(user, fio='New name', phone='124', phone_prev='123', updated_at='2090-01-01 00:00:01')
        ])


@unittest.skipUnless(os.environ.get('INTEGRATION') == '1', 'Set INTEGRATION=1 after setup')
class IntegrationTests(unittest.TestCase):
    """Exercise HTTP and verify persisted SCD behavior with SQL."""

    @classmethod
    def setUpClass(cls):
        configure()
        cls.url = 'http://localhost:' + os.environ['APP_PORT']
        cls.db = Database()

    def request(self, method, path, body=None, expected=200):
        data = None if body is None else json.dumps(body).encode()
        req = Request(self.url + path, data=data, method=method,
                      headers={'Content-Type': 'application/json'})
        try:
            response = urlopen(req, timeout=30)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            self.assertEqual(response.status, expected, raw)
            if path == '/ping':
                self.assertEqual(response.headers['Content-Length'], '0')
                self.assertEqual(raw, b'')
            return json.loads(raw) if raw else None

    def wait_for_rows(self, sql, expected):
        """Allow Kafka ingestion and replication to catch up, with a bounded wait."""
        deadline = time.monotonic() + 60
        while True:
            rows = self.db.rows(sql)
            if rows == expected:
                return
            if time.monotonic() >= deadline:
                self.assertEqual(rows, expected, sql)
            time.sleep(0.5)

    def publish(self, topic, messages):
        """Use the broker's CLI so the test host only needs the standard library."""
        compose_exec('energosbyt_kafka', 'env', 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m',
                     'kafka-console-producer', '--bootstrap-server', 'localhost:9092',
                     '--topic', topic, stdin=''.join(json.dumps(row) + '\n' for row in messages))

    def test_cluster_and_replicas(self):
        nodes = self.db.rows(
            "SELECT host_name, shard_num, replica_num, internal_replication "
            "FROM system.clusters WHERE cluster='energosbyt' ORDER BY host_name")
        self.assertEqual(nodes, [
            dict(host_name=host, shard_num=i // 2 + 1, replica_num=i % 2 + 1, internal_replication=1)
            for i, host in enumerate(HOSTS)])
        engines = {
            'dim_realty': 'ReplicatedMergeTree', 'dim_gauges': 'ReplicatedMergeTree',
            'dim_tariffs': 'ReplicatedReplacingMergeTree', 'dim_users': 'ReplicatedReplacingMergeTree',
            'fact_gauge_bindings': 'ReplicatedVersionedCollapsingMergeTree',
            'fact_meter_readings': 'ReplicatedReplacingMergeTree',
            'fact_invoice': 'ReplicatedMergeTree', 'fact_payments': 'ReplicatedMergeTree',
        }
        tables = self.db.rows(
            "SELECT hostName() AS host, name, engine FROM clusterAllReplicas('energosbyt', system.tables) "
            "WHERE database = {db:String}", {'db': self.db.name})
        actual = {(row['host'], row['name']): row['engine'] for row in tables}
        for host in HOSTS:
            for table, engine in engines.items():
                with self.subTest(host=host, table=table):
                    self.assertEqual(actual[host, table], engine)
                    self.assertEqual(actual[host, table + '_dist'], 'Distributed')
        self.wait_for_rows(
            "SELECT hostName() AS host, count() AS healthy "
            "FROM clusterAllReplicas('energosbyt', system.replicas) "
            f"WHERE database='{self.db.name}' AND NOT is_readonly "
            "AND total_replicas=2 AND active_replicas=2 GROUP BY host ORDER BY host",
            [dict(host=host, healthy=len(engines)) for host in HOSTS])

    def test_sharded_load(self):
        for table, per_object in (('fact_invoice', 36), ('fact_gauge_bindings', 1)):
            final = ' FINAL' if table == 'fact_gauge_bindings' else ''
            with self.subTest(table=table):
                self.wait_for_rows(
                    "SELECT hostName() AS host, (realty_id-1)%3 AS bucket, count() AS n, "
                    f"uniqExact(realty_id) AS objects FROM clusterAllReplicas('energosbyt', "
                    f"{self.db.name}.{table}){final} GROUP BY host, bucket ORDER BY host, bucket",
                    [dict(host=host, bucket=i // 2, n=per_object * size, objects=size)
                     for i, (host, size) in enumerate(zip(HOSTS, (334, 334, 333, 333, 333, 333)))])

    def test_kafka_configuration(self):
        topics = kafka('kafka-topics', '--list').splitlines()
        metadata = self.db.rows(
            "SELECT hostName() AS host, name, engine, engine_full "
            "FROM clusterAllReplicas('energosbyt', system.tables) "
            "WHERE database = {db:String} AND (engine='Kafka' OR startsWith(name, 'mv_kafka_'))",
            {'db': self.db.name})
        tables = {(row['host'], row['name']): row for row in metadata}
        self.assertEqual(len(tables), 12)
        for shard, host in enumerate(HOSTS[::2], 1):
            for stream, source, target in (('gauges', 'gauge_readings', 'meter_readings'),
                                           ('payments', 'payments', 'payments')):
                with self.subTest(host=host, stream=stream):
                    topic = f'{stream}_shard{shard}'
                    self.assertIn(topic, topics)
                    table = tables[host, f'kafka_{source}_shard{shard}']
                    self.assertEqual(table['engine'], 'Kafka')
                    for setting in (f"'{topic}'", f"'clickhouse_{topic}'", "'JSONEachRow'",
                                    "'energosbyt_kafka:9092'"):
                        self.assertIn(setting, table['engine_full'])
                    self.assertRegex(table['engine_full'], r'kafka_num_consumers\s*=\s*1\b')
                    view = tables[host, f'mv_kafka_to_{target}_shard{shard}']
                    self.assertEqual(view['engine'], 'MaterializedView')

    def check_replicated(self, table, field, controls):
        """Check both copies of each control and reject copies on other shards."""
        expected = []
        for i, host in enumerate(HOSTS):
            rid = 901 + i // 2
            rows = controls[rid]
            expected.append(dict(host=host, realty_id=rid, n=len(rows),
                                 total=sum(row[field] for row in rows)))
        final = ' FINAL' if table == 'fact_meter_readings' else ''
        self.wait_for_rows(
            f"SELECT hostName() AS host, realty_id, count() AS n, sum({field}) AS total "
            f"FROM clusterAllReplicas('energosbyt', {self.db.name}.{table}){final} "
            "WHERE realty_id BETWEEN 901 AND 903 GROUP BY host, realty_id ORDER BY host, realty_id",
            expected)
        # Direct remote() reads do not inherit credentials from remote_servers.
        for row in expected:
            host = row['host']
            with self.subTest(table=table, host=host):
                counts = self.db.rows(
                    f"SELECT count() AS n FROM remote('{host}', {self.db.name}.{table}){final} "
                    "WHERE realty_id = {id:UInt64}", {'id': row['realty_id']})
                self.assertEqual(counts, [{'n': row['n']}])

    def test_kafka_reading_corrections(self):
        controls = {}
        for shard in range(1, 4):
            rid = 900 + shard
            corrected = dict(user_id=rid, tariff_id=1, gauge_id=rid, reading_date='2026-10-01',
                             day_kw=125 + shard, night_kw=12)
            following = dict(corrected, day_kw=130 + shard, night_kw=14, reading_date='2026-10-02')
            controls[rid] = [corrected, following]
            self.publish(f'gauges_shard{shard}', [
                dict(corrected, realty_id=rid, day_kw=123, created_at='2026-10-01 12:00:00'),
                dict(corrected, realty_id=rid, created_at='2026-10-01 12:00:01'),
                dict(following, realty_id=rid, created_at='2026-10-02 12:00:00'),
            ])
        self.check_replicated('fact_meter_readings', 'day_kw', controls)
        for rid, rows in controls.items():
            with self.subTest(realty_id=rid):
                path = f'/realty/{rid}/readings?date_from=2026-10-01&date_to='
                self.assertEqual(self.request('GET', path + '2026-10-02'), {'readings': rows, 'count': 2})
                self.assertEqual(self.request('GET', path + '2026-10-01'), {'readings': rows[:1], 'count': 1})

    def test_kafka_payments_and_pagination(self):
        controls = {}
        for shard in range(1, 4):
            rid = 900 + shard
            controls[rid] = [dict(price=rid + (day * 7) % 11, invoice_deadline='2026-11-10',
                                  created_at=f'2026-11-{day:02d} 12:00:00') for day in range(1, 12)]
            self.publish(f'payments_shard{shard}', [dict(p, realty_id=rid, user_id=rid)
                                                   for p in controls[rid]])
        self.check_replicated('fact_payments', 'price', controls)
        for rid, rows in controls.items():
            with self.subTest(realty_id=rid):
                descending = rows[::-1]
                for query, page in (('', descending[:10]), ('?limit=2&offset=1', descending[1:3]),
                                    ('?limit=2&offset=10', descending[10:]),
                                    ('?limit=0', []), ('?offset=11', [])):
                    result = self.request('GET', f'/realty/{rid}/payments{query}')
                    self.assertEqual(result, {'payments': page, 'count': 11})

    def test_dataset(self):
        expected = {'dim_realty': 1000, 'dim_gauges': 1100, 'dim_users': 1000,
                    'dim_tariffs': 2, 'fact_gauge_bindings': 1000,
                    'fact_invoice': 36000}
        for table, count in expected.items():
            with self.subTest(table=table):
                final = '' if table in ('dim_realty', 'dim_gauges', 'fact_invoice') else ' FINAL'
                self.assertEqual(self.db.rows(f'SELECT count() n FROM {table}_dist{final}')[0]['n'], count)
        prices = self.db.rows(
            'SELECT count() AS billed, countIf(i.price != i.day_kw*t.price_day_kwph'
            ' + i.night_kw*t.price_night_kwph) AS wrong FROM fact_invoice_dist i GLOBAL INNER JOIN '
            '(SELECT * FROM dim_tariffs_dist FINAL) t ON i.tariff_id=t.id '
            'WHERE i.created_at>=t.valid_from AND i.created_at<t.valid_to')
        self.assertEqual(prices, [{'billed': 36000, 'wrong': 0}])

    def test_ping_and_errors(self):
        self.assertIsNone(self.request('GET', '/ping'))
        for path in ('/users/999999', '/realty/999999', '/tariffs?date=1900-01-01',
                     '/realty/999999/payments',
                     '/realty/999999/readings?date_from=2026-01-01&date_to=2026-01-31'):
            self.assertEqual(self.request('GET', path, expected=404), {'message': 'Not found'})
        for path in ('/tariffs', '/tariffs?date=2023-02-29', '/realty/1/invoices?limit=-1',
                     '/realty/1/readings?date_from=2026-02-29&date_to=2026-03-01',
                     '/realty/1/readings?date_to=2026-03-01',
                     '/realty/1/readings?date_from=2026-10-31&date_to=2026-10-01'):
            self.assertIn('message', self.request('GET', path, expected=400))
        for field in ('limit', 'offset'):
            for value in ('-1', '1.5', '', 'abc', str(2**64)):
                with self.subTest(field=field, value=value):
                    path = f'/realty/1/payments?{field}={value}'
                    self.assertIn('message', self.request('GET', path, expected=400))
        self.request('PATCH', '/users/1', {}, 400)
        self.request('POST', '/realty/1/readings', {}, 405)
        self.request('POST', '/realty/1/payments', {}, 405)
        self.request('POST', '/realty/1/gauges', {'gauge_id': 999999}, 404)

    def test_empty_streams(self):
        self.assertEqual(self.request('GET', '/realty/10/payments'), {'payments': [], 'count': 0})
        path = '/realty/10/readings?date_from=2026-10-01&date_to=2026-10-31'
        self.assertEqual(self.request('GET', path), {'readings': [], 'count': 0})

    def test_scd_users(self):
        sql = 'SELECT * FROM dim_users_dist FINAL WHERE id=950'
        old, = self.db.rows(sql)
        previous = old['updated_at']
        for change in ({'fio': 'New name'}, {'phone': '+79990000001'}, {'phone': '+79990000002'}):
            self.request('PATCH', '/users/950', change, 204)
            current, = self.db.rows(sql)
            self.assertEqual(current['created_at'], old['created_at'])
            self.assertGreater(current['updated_at'], previous)
            previous = current['updated_at']
        user = self.request('GET', '/users/950')
        self.assertEqual(user['fio'], 'New name')
        self.assertEqual(user['phone'], '+79990000002')
        self.assertEqual(user['phone_prev'], '+79990000001')
        self.request('PATCH', '/users/950', {'phone': user['phone']}, 204)
        self.assertEqual(self.request('GET', '/users/950')['phone_prev'], '+79990000001')
        self.assertEqual(self.db.rows('SELECT count() n FROM dim_users_dist FINAL WHERE id=950 AND fio={old:String}',
                                      {'old': old['fio']})[0]['n'], 0)

    def test_tariff_boundary_and_invoices(self):
        before = self.request('GET', '/tariffs?date=2025-10-31')
        after = self.request('GET', '/tariffs?date=2025-11-01')
        self.assertEqual(before['valid_to'], after['valid_from'])
        self.assertNotEqual(before['price_day_kwph'], after['price_day_kwph'])
        page = self.request('GET', '/realty/1/invoices?limit=2&offset=1')
        self.assertEqual(page['count'], 36)
        self.assertEqual(len(page['invoices']), 2)
        self.assertGreater(page['invoices'][0]['created_at'], page['invoices'][1]['created_at'])
        self.assertEqual(self.request('GET', '/realty/1/invoices?limit=0')['invoices'], [])

    def test_gauge_replacement(self):
        for gauge in (1099, 1100):
            self.request('POST', '/realty/900/gauges', {'gauge_id': gauge}, 201)
        rows = self.db.rows('SELECT * FROM fact_gauge_bindings_dist FINAL WHERE realty_id=900')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['sign'], 1)
        self.assertEqual(rows[0]['gauge_id'], 1100)
        self.assertEqual(rows[0]['version'], 3)


if __name__ == '__main__':
    unittest.main()
