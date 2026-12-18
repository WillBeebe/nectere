import tempfile
import unittest
from pathlib import Path

from bench import HERE, LOOKUP, publish, reader, seq, sync, trial, verify, walk, writers


class Catchup(unittest.TestCase):
    def test_interrupt_overwrite_concurrent_commit_and_resume(self):
        with tempfile.TemporaryDirectory(dir=HERE) as tmp:
            root = Path(tmp)
            a, b = writers(root)
            try:
                publish(a, 0, 20, 0, 20)
                cache = reader(root, "copy")
                self.assertEqual(sync(cache)["watermark"], 20)
                first = cache.execute("SELECT * FROM cache ORDER BY id").fetchall()
                publish(b, 1, 20, 7, 1, generation=1)

                def interrupt():
                    # This update commits to the source while another DB has uncommitted edits.
                    publish(a, 0, 20, 7, 1, generation=2)
                    raise InterruptedError("forced failure before cursor write")

                with self.assertRaises(InterruptedError):
                    sync(cache, after_copy=interrupt)
                cache.close()
                cache = reader(root, "copy")
                self.assertEqual(seq(cache), 20)
                self.assertEqual(cache.execute("SELECT * FROM cache ORDER BY id").fetchall(), first)

                def arrival():
                    publish(b, 1, 20, 8, 1, generation=3)

                # The snapshot excludes this arrival. Its next sequence belongs to the next pull.
                recovered = sync(cache, after_copy=arrival)
                self.assertEqual((recovered["rows"], recovered["watermark"]), (2, 22))
                self.assertEqual(cache.execute("SELECT seq FROM cache WHERE id=7").fetchone()[0], 22)
                self.assertEqual(cache.execute("SELECT seq FROM cache WHERE id=8").fetchone()[0], 9)
                cache.close()
                cache = reader(root, "copy")
                self.assertEqual(sync(cache)["rows"], 1)
                self.assertEqual(cache.execute("SELECT seq FROM cache WHERE id=8").fetchone()[0], 23)
                verify(cache, 20)
                self.assertEqual(sync(cache)["rows"], 0)
                cache.close()
            finally:
                a.close()
                b.close()

    def test_warm_indexes_and_no_duplicate_visits(self):
        with tempfile.TemporaryDirectory(dir=HERE) as tmp:
            a,b = writers(Path(tmp))
            try:
                publish(a, 0, 20, 0, 20)
                plans = [x[3] for x in a.execute("EXPLAIN QUERY PLAN "+LOOKUP, (7,))]
                self.assertEqual(sum("SEARCH" in x for x in plans), 2)
                self.assertFalse(any("SCAN" in x for x in plans))
                self.assertEqual(walk(a,0,1), 5)
                self.assertEqual(walk(a,0,3), 20)
            finally:
                a.close()
                b.close()

    def test_same_final_state(self):
        with tempfile.TemporaryDirectory(dir=HERE) as tmp:
            result = trial(Path(tmp), 1000)
            self.assertEqual(result["fresh"]["rows"], 1000)
            self.assertEqual(result["resume"]["rows"], 100)
            self.assertEqual(result["fresh"]["watermark"], result["resume"]["watermark"])


if __name__ == "__main__":
    unittest.main()
