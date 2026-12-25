"""Exercise real publication boundaries with generated CDC aggregates."""
from datetime import date, timedelta
import sqlite3
import unittest

from public_data import source, publish_history


class WindowCompleteness(unittest.TestCase):
    def test_partial_geography_gap_and_truncated_start(self):
        today = date(2026, 12, 25)
        first = date(2026, 10, 31)
        rows = [{"week_ending": str(first + timedelta(weeks=n)), "jurisdiction": state}
                for n in range(7) for state in source._JURISDICTIONS]
        source.verify_window(rows, today)
        for subset in (rows[1:], rows[57:], rows[:57] + rows[114:], rows + rows[:1],
                       rows[:-1], rows + [dict(rows[-1], jurisdiction="foreign")]):
            with self.subTest(n=len(subset)), self.assertRaises(ValueError):
                source.verify_window(subset, today)

    def test_malformed_provider_metrics_never_turn_into_counts(self):
        for value in ("1_000", " 7", "2\n", "７", "1__2"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                source._number(value, "beds", "BIGINT")
        for value in ("7.0", "7e0", 7):
            self.assertEqual(source._number(value, "beds", "BIGINT"), 7)

    def test_complete_history_may_grow_but_never_silently_lose_existing_keys(self):
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE incoming(source_key TEXT)")
            db.execute("CREATE TABLE existing(source_key TEXT)")
            db.executemany("INSERT INTO incoming VALUES (?)", [("a",), ("b",)])
            sql = publish_history.history_preflight("existing", "incoming", "source_key")
            for keys, expected in (([], True), (["a"], True), (["a","b"], True),
                                   (["a","a"], False), (["c"], False), ([None], False),
                                   (["a","b","c"], False), ([" a"], False)):
                db.execute("DELETE FROM existing")
                db.executemany("INSERT INTO existing VALUES (?)", [(k,) for k in keys])
                with self.subTest(keys=keys):
                    self.assertEqual(db.execute(sql).fetchone() == (2, 2), expected)
