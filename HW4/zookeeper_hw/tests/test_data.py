import tempfile
import unittest
from pathlib import Path
from zk_lab.data import (manifest, empty_state, calculate_part, save_checkpoint,
                         read_checkpoint, verify, summary)


class DataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = manifest()

    def test_complete_pairs_equal_hw3(self):
        state = empty_state()
        for part in self.m['parts']:
            calculate_part(state, part)
        self.assertEqual(verify(state)['unique_pairs'], 11950)
        self.assertEqual(summary(state)['pair_occurrences'], 46696)

    def test_resume_from_third_part(self):
        state = empty_state()
        for part in self.m['parts'][:3]:
            calculate_part(state, part)
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'checkpoint.json'
            sha = save_checkpoint(path, state, self.m['source_sha256'])
            restored = read_checkpoint(path, sha, self.m['source_sha256'])
            self.assertEqual(restored, state)
            self.assertEqual(restored['rows'], 60000)
            for part in self.m['parts'][restored['next_part']:]:
                calculate_part(restored, part)
            self.assertEqual(verify(restored)['rows'], 229388)
            path.write_text('broken', encoding='utf-8')
            with self.assertRaises(ValueError):
                read_checkpoint(path, sha, self.m['source_sha256'])

    def test_checkpoint_rejects_another_dataset(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'checkpoint.json'
            sha = save_checkpoint(path, empty_state(), self.m['source_sha256'])
            with self.assertRaises(ValueError):
                read_checkpoint(path, sha, 'other-dataset')
