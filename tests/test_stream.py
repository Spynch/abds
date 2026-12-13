"""Verify the CSV datasets and the stream without a broker or a database."""
import csv
import unittest
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.generate import TABLES, generate
from scripts.streamer import events, topic


REALTY = set(range(1, 1001))
START = date(2023, 11, 1)
END = date(2026, 10, 31)


class RoutingTests(unittest.TestCase):
    def test_one_based_topics(self):
        for stream in ('gauges', 'payments'):
            for rid, shard in ((1, 1), (2, 2), (3, 3), (4, 1), (999, 3), (1000, 1), (2**64 - 1, 3)):
                with self.subTest(stream=stream, realty_id=rid):
                    self.assertEqual(topic(stream, rid), f'{stream}_shard{shard}')


class DatasetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temporary = TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.directory = Path(temporary.name)
        generate(cls.directory)
        cls.data = {}
        for table in TABLES:
            with (cls.directory / f'{table}.csv').open(encoding='utf-8', newline='') as source:
                cls.data[table] = list(csv.reader(source))

    def test_only_six_headerless_datasets(self):
        expected = {'dim_realty': 1000, 'dim_gauges': 1100, 'dim_users': 1000,
                    'dim_tariffs': 2, 'fact_gauge_bindings': 1200, 'fact_invoice': 36000}
        self.assertCountEqual(TABLES, expected.keys())
        self.assertEqual({p.stem for p in self.directory.glob('*.csv')}, set(expected))
        self.assertEqual({name: len(rows) for name, rows in self.data.items()}, expected)
        for table in ('dim_realty', 'dim_users', 'dim_gauges'):
            ids = {int(row[0]) for row in self.data[table]}
            self.assertEqual(ids, set(range(1, expected[table] + 1)))
        self.assertEqual({row[3] for row in self.data['dim_realty']}, {'nrcp', 'flat'})
        self.assertGreater(len({row[1] for row in self.data['dim_realty']}), 1)

    def test_replacements_cancel_the_same_version(self):
        balance = Counter()
        for gauge, realty, created, sign, version in self.data['fact_gauge_bindings']:
            self.assertIn(sign, ('1', '-1'))
            balance[int(realty), int(gauge), created, int(version)] += int(sign)
        self.assertEqual(Counter(balance.values()), {0: 100, 1: 1000})
        active = {rid: (gauge, version) for (rid, gauge, _, version), n in balance.items() if n}
        self.assertEqual(active, {rid: (rid + 1000, 2) if rid <= 100 else (rid, 1)
                                  for rid in REALTY})

    def test_monthly_invoices_and_tariff_history(self):
        first, second = sorted(self.data['dim_tariffs'], key=lambda row: row[4])
        self.assertEqual(first[0], second[0])
        self.assertEqual(first[5], second[4])
        self.assertEqual(second[5], '2099-01-01 00:00:00')
        self.assertNotEqual(first[2:4], second[2:4])
        months = set()
        for realty, user, tariff, gauge, day, night, price, deadline, created in self.data['fact_invoice']:
            issued = date.fromisoformat(created[:10])
            self.assertTrue(START <= issued <= END)
            self.assertEqual((issued + timedelta(days=1)).day, 1)
            self.assertEqual(deadline, (issued + timedelta(days=10)).isoformat())
            version = first if created < second[4] else second
            self.assertEqual((user, tariff), (realty, version[0]))
            self.assertEqual(int(price), int(day) * int(version[2]) + int(night) * int(version[3]))
            months.add((int(realty), deadline))
        self.assertEqual(len(months), 36000)
        self.assertEqual({rid for rid, _ in months}, REALTY)

    def test_daily_stream_and_payments(self):
        """Check the complete stream retaining only current and month-end values."""
        dates = [(START + timedelta(days=i)).isoformat() for i in range((END - START).days + 1)]
        following = dict(zip([None] + dates, dates))
        latest = {}
        month_end = {}
        payments = defaultdict(list)
        first_seen = {}
        last_seen = {}
        corrections = 0
        for index, (channel, row) in enumerate(events(self.directory)):
            rid = row['realty_id']
            self.assertIs(type(rid), int)
            self.assertIn(rid, REALTY)
            self.assertIs(type(row['user_id']), int)
            self.assertEqual(row['user_id'], rid)
            self.assertEqual(len(row['created_at']), 19)
            self.assertEqual(datetime.fromisoformat(row['created_at']).isoformat(' '), row['created_at'])
            stream = 'payments' if 'price' in row else 'gauges'
            self.assertEqual(channel, f'{stream}_shard{(rid - 1) % 3 + 1}')
            first_seen.setdefault(channel, index)
            last_seen[channel] = index
            if stream == 'payments':
                self.assertIs(type(row['price']), int)
                self.assertGreater(row['price'], 0)
                payments[rid, row['invoice_deadline']].append(row['price'])
                continue

            day = row['reading_date']
            for key in ('tariff_id', 'gauge_id', 'day_kw', 'night_kw'):
                self.assertIs(type(row[key]), int)
            old = latest.get(rid, {})
            if day == old.get('reading_date'):
                self.assertGreater(row['created_at'], old['created_at'])
                corrections += 1
            else:
                self.assertEqual(day, following[old.get('reading_date')])
                if old.get('gauge_id') == row['gauge_id']:
                    self.assertGreaterEqual(row['day_kw'], old['day_kw'])
                    self.assertGreaterEqual(row['night_kw'], old['night_kw'])
            self.assertEqual(row['tariff_id'], 1)
            self.assertEqual(row['gauge_id'], rid + 1000 if rid <= 100 and day >= '2025-11-01' else rid)
            latest[rid] = row
            month_end[rid, day[:7]] = row['day_kw'], row['night_kw']

        self.assertEqual(len(first_seen), 6)
        self.assertLess(max(first_seen.values()), min(last_seen.values()))  # Interleaved streams.
        self.assertEqual(set(latest), REALTY)
        self.assertEqual({row['reading_date'] for row in latest.values()}, {END.isoformat()})
        self.assertGreater(corrections, 0)
        self.check_billing(month_end, payments)

    def check_billing(self, month_end, payments):
        totals = defaultdict(int)
        bills = {}
        for realty, _, _, gauge, day, night, price, deadline, created in sorted(
                self.data['fact_invoice'], key=lambda row: row[8]):
            rid = int(realty)
            bills[rid, deadline] = int(price)
            totals[gauge, 'day'] += int(day)
            totals[gauge, 'night'] += int(night)
            self.assertEqual(month_end[rid, created[:7]], (totals[gauge, 'day'], totals[gauge, 'night']),
                             (rid, created, gauge))
        self.assertFalse(payments.keys() - bills.keys())
        self.assertLess(len(payments), len(bills))
        self.assertTrue(any(len(parts) > 1 for parts in payments.values()))
        paid = {key: sum(parts) for key, parts in payments.items()}
        self.assertGreater(sum(amount == bills[key] for key, amount in paid.items()), len(bills) // 2)
        self.assertTrue(0 < sum(paid.values()) < sum(bills.values()))
