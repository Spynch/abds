"""Manage the lab cluster from the host with the HTTP client and Compose."""
import shutil
import subprocess
import sys
import time
from pathlib import Path
from string import Template

from app.db import Database
from scripts.generate import TABLES

ROOT = Path(__file__).resolve().parents[1]
LOCAL_TABLES = (*TABLES, 'fact_meter_readings', 'fact_payments')
PRIMARY = {1: 'energosbyt_ch1', 2: 'energosbyt_ch3', 3: 'energosbyt_ch5'}
SUBSCRIPTIONS = {f'{stream}_shard{shard}': service for shard, service in PRIMARY.items()
                 for stream in ('gauges', 'payments')}
TOPICS = set(SUBSCRIPTIONS)
GROUPS = {'clickhouse_' + topic for topic in TOPICS}
COMPOSE = ['docker', 'compose', '--env-file', '.env.local']


def sql(filename, db, **values):
    """Expand only dollar placeholders, preserving Keeper's {shard} and {replica}."""
    template = (ROOT / 'sql' / filename).read_text(encoding='utf-8')
    return Template(template).substitute(database=db.name, **values)


def compose_exec(service, *command, stdin=None):
    """Run tools from the pinned service images without a local CLI install."""
    result = subprocess.run(
        [*COMPOSE, 'exec', '-T', service, *command],
        cwd=ROOT, input=stdin, encoding='utf-8', stdout=subprocess.PIPE, timeout=120,
    )
    if result.returncode:
        raise RuntimeError(f'{service} {command[0]} failed ({result.returncode}): {result.stdout}')
    return result.stdout.strip()


def wait_for(description, ready):
    deadline = time.monotonic() + 120
    while not ready():
        if time.monotonic() >= deadline:
            raise TimeoutError(f'Timed out waiting for {description}')
        time.sleep(2)


def schema(db):
    """Wait for both replicas of each table before issuing quorum inserts."""
    for statement in sql('schema.sql', db).split(';'):
        if statement.strip():
            db.execute(statement, database=False)

    def replicated():
        result = db.execute(f"""
            SELECT count()
            FROM clusterAllReplicas('energosbyt', system.replicas)
            WHERE database = '{db.name}' AND table IN {LOCAL_TABLES}
              AND active_replicas = 2 AND NOT is_readonly AND NOT is_session_expired
        """)
        return int(result) == len(LOCAL_TABLES) * 2 * len(PRIMARY)

    wait_for('all ClickHouse replicas', replicated)


def kafka(tool, *args):
    output = compose_exec('energosbyt_kafka', 'env', 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m',
                          tool, '--bootstrap-server', 'localhost:9092', *args)
    # kafka-consumer-groups can print a failure and still exit with status zero.
    if ('--list' in args or '--describe' in args) and 'Error:' in output:
        raise RuntimeError(f'{tool}: {output}')
    return output


def drain(_db):
    """Wait for offsets committed by ClickHouse after the producer flushed."""
    def caught_up():
        report = kafka('kafka-consumer-groups', '--describe', '--all-groups')
        complete = set()
        for line in report.splitlines():
            fields = line.split()
            if len(fields) >= 6 and fields[0] in GROUPS:
                # An empty partition can have no committed offset yet.
                current, end = fields[3:5]
                if end == '0' or (end.isdigit() and current == end):
                    complete.add(fields[0])
        return complete == GROUPS

    wait_for('zero consumer lag', caught_up)


def local_sql(service, statements):
    compose_exec(service, 'sh', '-c',
                 'exec clickhouse-client --user "$CLICKHOUSE_USER" '
                 '--password "$CLICKHOUSE_PASSWORD" --multiquery', stdin=statements)


def kafka_schema(db):
    """Create each stream on its primary and wait for actual partition assignments."""
    for topic in sorted(TOPICS):
        kafka('kafka-topics', '--create', '--if-not-exists', '--topic', topic,
              '--partitions', '1', '--replication-factor', '1')
    for shard, service in PRIMARY.items():
        local_sql(service, sql('kafka.sql', db, shard=shard))

    def subscribed():
        result = db.execute(f"""
            SELECT hostName(), arrayJoin(assignments.topic)
            FROM clusterAllReplicas('energosbyt', system.kafka_consumers)
            WHERE database = '{db.name}'
        """)
        expected = [f'{service}\t{topic}' for topic, service in SUBSCRIPTIONS.items()]
        return sorted(result.decode().splitlines()) == sorted(expected)

    wait_for('Kafka consumers on ch1, ch3 and ch5', subscribed)


def load(db):
    """Replace only the six CSV datasets. Check all inputs before truncating."""
    files = {table: ROOT / 'data' / f'{table}.csv' for table in TABLES}
    missing = [table for table, path in files.items() if not path.is_file() or not path.stat().st_size]
    if missing:
        raise SystemExit('Run make gen first. Missing or empty: ' + ', '.join(missing))
    for table, path in files.items():
        db.execute(f'TRUNCATE TABLE {table} ON CLUSTER energosbyt SYNC')
        db.execute(f'INSERT INTO {table}_dist SETTINGS distributed_foreground_insert=1, '
                   'insert_quorum=2, insert_deduplicate=0, input_format_csv_detect_header=0 '
                   'FORMAT CSV', payload=path.read_bytes())
        print('Loaded ' + table, flush=True)


def clean_keeper(db):
    """Keep the live DDL queue's sequence counter, remove its completed entries."""
    queue = '/clickhouse/task_queue/ddl'
    active = db.execute("""
        SELECT count() FROM clusterAllReplicas('energosbyt', system.replicas)
        WHERE startsWith(zookeeper_path, '/clickhouse/tables/')
    """, database=False)
    if int(active):
        raise RuntimeError('Refusing to remove Keeper metadata still used by replicas')

    def paths():
        return db.execute(f"""
            SELECT concat(path, '/', name) FROM system.zookeeper
            WHERE path = '{queue}' AND match(name, '^query-[0-9]+$')
            UNION ALL
            SELECT '/clickhouse/tables' FROM system.zookeeper
            WHERE path = '/clickhouse' AND name = 'tables'
        """, database=False).decode().splitlines()

    pending = paths()
    if pending:
        compose_exec('energosbyt_ch1', 'clickhouse', 'keeper-client',
                     '--host', 'energosbyt_keeper1', '--port', '9181', '--query',
                     '; '.join(f"rmr '{path}' 100000" for path in pending))
        wait_for('Keeper cleanup', lambda: not paths())


def recover_windows_deletion(deleted):
    """Recover only a confirmed NTFS rename failure after KRaft deleted the topics."""
    service = 'energosbyt_kafka'
    exited = subprocess.check_output(
        [*COMPOSE, 'ps', '-a', '--status', 'exited', '-q', service], cwd=ROOT)
    if not exited.strip():
        return False
    log = subprocess.check_output(
        [*COMPOSE, 'logs', '--no-color', '--tail', '200', service], cwd=ROOT,
        encoding='utf-8', errors='replace')
    if not any(f'AccessDeniedException: /var/lib/kafka/data/{topic}-0 -> ' in log
               for topic in deleted):
        return False
    # Docker Desktop cannot rename an open partition directory on a Windows
    # bind mount. Only discard orphaned files for the six single-partition topics.
    for topic in deleted & TOPICS:
        path = ROOT / 'volume' / 'kafka' / f'{topic}-0'
        if path.is_dir() and path.resolve() == path:
            shutil.rmtree(path)
    print('Restarting Kafka after Windows blocked partition deletion', flush=True)
    subprocess.run([*COMPOSE, 'up', '-d', '--no-deps', '--wait', service],
                   cwd=ROOT, timeout=180, check=True)
    return True


def clean_kafka():
    """Only delete the lab's own groups and topics, including partial setups."""
    def remove_groups():
        groups = GROUPS.intersection(kafka('kafka-consumer-groups', '--list').splitlines())
        if not groups:
            return True
        options = [arg for group in sorted(groups) for arg in ('--group', group)]
        # A session may linger briefly after DROP. Recheck the broker after deletion.
        kafka('kafka-consumer-groups', '--delete', *options)
        return False

    def topics():
        return TOPICS.intersection(kafka('kafka-topics', '--list').splitlines())

    wait_for('consumer groups to disappear', remove_groups)
    existing = topics()
    if existing:
        pattern = '^(' + '|'.join(sorted(existing)) + ')$'
        kafka('kafka-topics', '--delete', '--if-exists', '--topic', pattern)
        try:
            wait_for('Kafka topic deletion', lambda: not topics())
        except RuntimeError:
            if sys.platform != 'win32' or not recover_windows_deletion(existing):
                raise
            wait_for('Kafka topic deletion', lambda: not topics())


def teardown(db):
    """Stop ingestion first, then drop replicas synchronously before touching Keeper."""
    for shard, service in PRIMARY.items():
        local_sql(service, f"""
            DROP TABLE IF EXISTS {db.name}.mv_kafka_to_meter_readings_shard{shard} SYNC;
            DROP TABLE IF EXISTS {db.name}.mv_kafka_to_payments_shard{shard} SYNC;
            DROP TABLE IF EXISTS {db.name}.kafka_gauge_readings_shard{shard} SYNC;
            DROP TABLE IF EXISTS {db.name}.kafka_payments_shard{shard} SYNC;
        """)
    for suffix in ('_dist', ''):
        for table in LOCAL_TABLES:
            db.execute(f'DROP TABLE IF EXISTS {db.name}.{table}{suffix} ON CLUSTER energosbyt SYNC',
                       database=False)
    clean_keeper(db)
    clean_kafka()


def main():
    commands = {'schema': schema, 'kafka-schema': kafka_schema, 'load': load,
                'teardown': teardown, 'drain': drain}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        raise SystemExit('Usage: python -m scripts.manage ' + '|'.join(commands))
    command = sys.argv[1]
    started = time.monotonic()
    commands[command](Database())
    print(f'{command}: {time.monotonic()-started:.2f}s', flush=True)


if __name__ == '__main__':
    main()
