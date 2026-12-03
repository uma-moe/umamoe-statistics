import copy
import pathlib
import sys
import unittest
from unittest.mock import Mock, patch
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import pipeline
from player_usage import usage_required, validate_usage


def valid_data():
    return {'totalPlayers': 2, 'archetypes': {'1-2-3': 2},
            'pairs': [{'card': card, 'style': style, 'players': 2} for card, style in [(10, 1), (20, 2), (30, 3)]],
            'contexts': {'10:1/1-2-3': 2, '20:2/1-2-3': 2, '30:3/1-2-3': 2},
            'skills': [{'id': 100, 'style': 0, 'players': 2}, {'id': 100, 'style': 1, 'players': 1}]}


class UsageTests(unittest.TestCase):
    def test_cutover_only_applies_to_new_cm20_snapshots(self):
        self.assertFalse(usage_required('cm20-2026-10-01'))
        self.assertFalse(usage_required('cm19-2026-10-02'))
        self.assertTrue(usage_required('cm20-2026-10-02'))
        self.assertTrue(usage_required('cm20-2026-10-03'))

    def test_activation_requires_usage_for_new_snapshot(self):
        cursor = Mock()
        cursor.fetchone.return_value = None
        with patch.object(pipeline, 'CAMPAIGN', 'cm20'):
            with self.assertRaises(AssertionError):
                pipeline.activate_cm20_snapshot(cursor, 'cm20-2026-10-02')
            self.assertEqual(cursor.execute.call_count, 1)
            self.assertNotIn('UPDATE', cursor.execute.call_args[0][0])
            cursor.reset_mock()
            pipeline.activate_cm20_snapshot(cursor, 'cm20-2026-10-01')
            self.assertEqual(cursor.execute.call_count, 1)
            self.assertIn('UPDATE', cursor.execute.call_args[0][0])

    def test_valid_population(self):
        validate_usage(valid_data())

    def test_all_team_counts_include_extra_owners_and_allow_overlapping_styles(self):
        data=valid_data()
        data['allTeamCounts']={'totalPlayers':3,'pairs':[
            {'card':10,'style':1,'players':3},{'card':10,'style':4,'players':2},
            {'card':20,'style':2,'players':3},{'card':30,'style':3,'players':2}],
            'cardPlayers':{'10':3,'20':3,'30':2}}
        validate_usage(data)
        data['allTeamCounts']['pairs'][0]['players']=1
        with self.assertRaises(AssertionError):validate_usage(data)

    def test_invalid_aggregates_prevent_publication(self):
        changes = [lambda d: d.update(totalPlayers=0),
                   lambda d: d['archetypes'].update({'1-2-3': 1}),
                   lambda d: d['pairs'][0].update(players=1),
                   lambda d: d['contexts'].update({'10:1/1-2-3': 1}),
                   lambda d: d['skills'][1].update(players=3),
                   lambda d: d['skills'].append(copy.deepcopy(d['skills'][0]))]
        for change in changes:
            with self.subTest(change=change):
                data = valid_data()
                change(data)
                with self.assertRaises(AssertionError):
                    validate_usage(data)


if __name__ == '__main__':
    unittest.main()
