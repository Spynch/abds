"""Replay a calendar of meter readings and payments through Kafka."""
import csv
import json
import os
import signal
import time
from collections import defaultdict
from datetime import timedelta
from pathlib import Path

from scripts.generate import END, START, consumption


def topic(stream, realty_id):
    """Match the zero-based Distributed key to one-based Kafka suffixes."""
    return f'{stream}_shard{(realty_id - 1) % 3 + 1}'


def payments(identifier, owner, price, deadline):
    """Leave every tenth bill unpaid and split two out of ten in half."""
    bucket = (identifier + int(deadline[5:7])) % 10
    if bucket == 0:
        return
    parts = (price // 2, price - price // 2) if bucket <= 2 else (price,)
    for day, amount in zip(('02', '08'), parts):
        yield {'realty_id': identifier, 'user_id': owner, 'price': amount,
               'invoice_deadline': deadline, 'created_at': deadline[:8] + day + ' 12:00:00'}


def events(directory=Path('data')):
    """Interleave both streams, with at most one month's invoices active per day."""
    invoices = defaultdict(dict)
    with (directory / 'dim_realty.csv').open(encoding='utf-8', newline='') as source:
        objects = [int(row[0]) for row in csv.reader(source)]
    with (directory / 'fact_invoice.csv').open(encoding='utf-8', newline='') as source:
        for rid, user, tariff, gauge, _, _, price, deadline, created in csv.reader(source):
            invoices[created[:7]][int(rid)] = (int(user), int(tariff), int(gauge),
                                               int(price), deadline)

    totals = defaultdict(lambda: [0, 0])
    for offset in range((END - START).days + 1):
        current = START + timedelta(days=offset)
        iso = current.isoformat()
        monthly = invoices[iso[:7]]
        for identifier in objects:
            owner, tariff, gauge, price, deadline = monthly[identifier]
            day, night = consumption(identifier, offset)
            meter = totals[gauge]
            meter[0] += day
            meter[1] += night
            reading = dict(realty_id=identifier, user_id=owner, tariff_id=tariff,
                           gauge_id=gauge, reading_date=iso, day_kw=meter[0],
                           night_kw=meter[1], created_at=iso + ' 12:00:00')
            channel = topic('gauges', identifier)
            if (identifier * 17 + offset * 31) % 100 < 3:
                yield channel, dict(reading, day_kw=meter[0] + 1)
                reading['created_at'] = iso + ' 12:00:01'
            yield channel, reading
            # Spread the month's payments over the replay, including day one.
            if (identifier - 1) % 28 == current.day - 1:
                for payment in payments(identifier, owner, price, deadline):
                    yield topic('payments', identifier), payment


def main():
    """Batch asynchronously per partition and flush on SIGTERM."""
    from confluent_kafka import Producer

    stopping = False
    errors = []

    def stop(*_):
        nonlocal stopping
        stopping = True

    def delivered(error, message):
        if error:
            errors.append(f'{message.topic()}: {error}')

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    producer = Producer({
        'bootstrap.servers': f"{os.environ['KAFKA_HOST']}:{os.environ['KAFKA_PORT']}",
        'enable.idempotence': True, 'compression.type': 'lz4',
        'linger.ms': 40, 'batch.num.messages': 5000,
        'delivery.timeout.ms': 20000, 'delivery.report.only.error': True,
    })
    started = time.monotonic()
    count = 0
    for channel, row in events():
        if stopping or errors:
            break
        data = json.dumps(row, separators=(',', ':')).encode()
        while True:
            try:
                producer.produce(channel, value=data, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.1)
        count += 1
        if count % 5000 == 0:
            producer.poll(0)
            time.sleep(0.1)
        if count % 100000 == 0:
            print(f'Queued {count:,} messages')
    pending = producer.flush(22)
    if pending or errors:
        raise SystemExit(f'{pending} pending, {len(errors)} delivery errors: {errors[:1]}')
    print(f'Delivered {count:,} messages in {time.monotonic() - started:.1f}s')


if __name__ == '__main__':
    main()
