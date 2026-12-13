import pathlib
import sys
import unittest

import numpy as np

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from support_card_usage import support_card_usage, top_team_mask


def fake_interval(wins, exposures):
    """Stand-in for the preview script's interval(); records block totals so tests can check them."""
    return [int(wins.sum()), int(exposures.sum())]


def build(owner_ids, team_decks, member_wins=None, counts=None):
    teams = len(owner_ids)
    if counts is None:
        counts = np.full((1, teams), 10, dtype=np.uint16)
    if member_wins is None:
        member_wins = np.zeros((counts.shape[0], teams, 3), dtype=np.uint16)
    return support_card_usage(np.array(owner_ids, dtype=np.int32), team_decks, member_wins, counts, fake_interval)


def by_id(usage):
    return {c['id']: c for c in usage['cards']}


class SupportCardUsageTests(unittest.TestCase):
    def test_whale_with_near_identical_teams_counts_once_as_owner(self):
        whale = [[(30001, 4)], [(30001, 4)], [(30002, 0)]]
        usage = build([0, 0, 0, 1], [whale, whale, whale, [[(30001, 2)], [], []]])
        card = by_id(usage)[30001]
        self.assertEqual(card['owners'], 2)
        self.assertEqual(card['teams'], 4)
        self.assertEqual(card['runners'], 7)
        self.assertEqual(usage['totals']['owners'], 2)
        self.assertEqual(usage['totals']['runnersWithDeck'], 10)
        self.assertEqual(usage['cards'][0]['id'], 30001)

    def test_limit_breaks_bucket_runners_by_lb(self):
        usage = build([0, 1], [[[(30001, 0)], [(30001, 4)], [(30001, 4)]], [[(30001, 2)], [], [(30001, 4), (30001, 3)]]])
        card = by_id(usage)[30001]
        # The duplicate card in one deck counts once, with its first limit break.
        self.assertEqual(card['limitBreaks'], [1, 0, 1, 0, 3])
        self.assertEqual(sum(card['limitBreaks']), card['runners'])

    def test_runners_differing_only_in_deck_both_count(self):
        usage = build([0], [[[(30001, 4)], [(30002, 4)], []]])
        cards = by_id(usage)
        self.assertEqual(cards[30001]['runners'], 1)
        self.assertEqual(cards[30002]['runners'], 1)

    def test_individual_rate_sums_wins_and_exposures_per_carrying_runner(self):
        counts = np.array([[10, 30], [10, 0]], dtype=np.uint16)
        member_wins = np.zeros((2, 2, 3), dtype=np.uint16)
        member_wins[0, 0] = [4, 1, 0]
        member_wins[1, 0] = [2, 0, 0]
        member_wins[0, 1] = [0, 0, 9]
        decks = [[[(30001, 4)], [], []], [[], [], [(30001, 4)]]]
        card = by_id(build([0, 1], decks, member_wins, counts))[30001]
        self.assertEqual(card['individualWins'], 4 + 2 + 9)
        self.assertEqual(card['runnerExposures'], 20 + 30)
        self.assertEqual(card['individualCI'], [15, 50])

    def test_team_stats_count_a_team_once_when_several_members_carry_the_card(self):
        counts = np.array([[10, 20]], dtype=np.uint16)
        member_wins = np.zeros((1, 2, 3), dtype=np.uint16)
        member_wins[0, 0] = [3, 2, 1]
        member_wins[0, 1] = [0, 5, 0]
        decks = [[[(30001, 4)], [(30001, 4)], []], [[], [], [(30002, 4)]]]
        card = by_id(build([0, 1], decks, member_wins, counts))[30001]
        self.assertEqual(card['teamExposures'], 10)
        self.assertEqual(card['teamWins'], 6)  # third member's win counts for the team
        self.assertEqual(card['teamCI'], [6, 10])
        self.assertEqual(card['runnerExposures'], 20)
        self.assertEqual(card['individualWins'], 5)

    def test_top_teams_are_top_tenth_by_wilson_lower_bound(self):
        # Team 0 has the best raw rate but few races; team 1 has the best lower bound.
        team_wins = np.array([1, 450, 400] + [10] * 8)
        team_n = np.array([1, 1000, 1000] + [100] * 8)
        top = top_team_mask(team_wins, team_n)
        self.assertEqual(top.sum(), 2)  # ceil(11 * 0.1)
        self.assertTrue(top[1] and top[2])

    def test_top_owners_only_count_owners_of_top_teams_carrying_the_card(self):
        counts = np.full((1, 10), 100, dtype=np.uint16)
        member_wins = np.zeros((1, 10, 3), dtype=np.uint16)
        member_wins[0, 0, 0] = 90
        decks = [[[(30001, 4)], [], []]] + [[[(30001, 4)], [(30002, 4)], []]] * 9
        usage = build(list(range(10)), decks, member_wins, counts)
        cards = by_id(usage)
        self.assertEqual(usage['totals']['topTeams'], 1)
        self.assertEqual(usage['totals']['topOwners'], 1)
        self.assertEqual(cards[30001]['topOwners'], 1)
        self.assertEqual(cards[30002]['topOwners'], 0)


if __name__ == '__main__':
    unittest.main()
