import tempfile
import unittest
from unittest.mock import patch
from relay import events, transform, lake, publish


class Replay(unittest.TestCase):
    def test_counts(self):
        clean, quarantine, report = transform(events())
        self.assertEqual((len(clean),len(quarantine),len(report)),(1152,12,3))
        self.assertEqual(sum(x["starts"] for x in report),1152)
        self.assertTrue(all(x["starts"]==384 for x in report))

    def test_replay(self):
        rows=events()
        self.assertEqual(transform(rows)[2],transform(rows[::-1]+rows)[2])
        x=next(r for r in rows if not r["internal"] and r["watched"]==r["duration"])
        with self.assertRaises(ValueError):
            transform([x,dict(x,watched=0)])

    def test_storage(self):
        with tempfile.TemporaryDirectory() as root:
            self.assertEqual(lake(events(),root),lake(events(),root))

    def test_upsert(self):
        with patch("psycopg.connect") as db:
            publish(transform(events())[2],"test")
            sql, rows=db.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.executemany.call_args.args
            self.assertIn("ON CONFLICT",sql)
            self.assertEqual(len(rows),3)


if __name__=="__main__":
    unittest.main()
