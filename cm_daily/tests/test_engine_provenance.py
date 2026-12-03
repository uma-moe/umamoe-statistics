import json
import pathlib
import sys
import tempfile
import unittest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from engine_provenance import check_engine_compatibility


class EngineProvenanceTests(unittest.TestCase):
    def test_resource_rollout_is_nonblocking_audited_and_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            old = {'binary': 'same-engine', 'resources': 'old-resources'}
            new = {**old, 'resources': 'new-resources'}
            for stage in ('probe-to-screen', 'competitive-review', 'selection-to-publication', 'adaptive-confirmation'):
                for _ in range(2):
                    check_engine_compatibility(root, old, new, stage)
            records = json.loads((root / 'engine-changes.json').read_text())
            self.assertEqual(len(records), 4)
            self.assertTrue(all(not r['blocking'] for r in records))
            self.assertTrue(all(r['fromResources'] == 'old-resources' and r['toResources'] == 'new-resources' for r in records))

    def test_binary_and_combined_changes_are_nonblocking(self):
        with tempfile.TemporaryDirectory() as root:
            for resources in ('r', 'new-r'):
                for _ in range(2):
                    check_engine_compatibility(root, {'binary': 'old', 'resources': 'r'},
                                               {'binary': 'new', 'resources': resources}, 'publication')
            records = json.loads((pathlib.Path(root) / 'engine-changes.json').read_text())
            self.assertEqual(len(records), 2)
            self.assertTrue(all(r['fromBinary'] == 'old' and r['toBinary'] == 'new' and not r['blocking'] for r in records))

    def test_unchanged_and_missing_provenance(self):
        with tempfile.TemporaryDirectory() as root:
            status = {'binary': 'same', 'resources': 'same'}
            self.assertIsNone(check_engine_compatibility(root, status, status, 'screen'))
            self.assertFalse((pathlib.Path(root) / 'engine-changes.json').exists())
            with self.assertRaisesRegex(RuntimeError, 'Missing simulator'):
                check_engine_compatibility(root, status, {'resources': 'r'}, 'screen')


if __name__ == '__main__':
    unittest.main()
