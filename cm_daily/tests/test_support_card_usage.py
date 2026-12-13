import pathlib
import sys
import unittest

import numpy as np

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from support_card_usage import support_card_usage, top_team_mask


def fake_interval(wins, exposures):
    """Stand-in for the preview script's interval(); records block totals so tests can check them."""
    return [int(wins.sum()), int(exposures.sum())]


def build(owner_ids, team_decks, member_wins=None, counts=None, styles=None, member_top3=None, scores=None):
    teams = len(owner_ids)
    if styles is None:
        styles = [[1, 2, 3]] * teams
    if counts is None:
        counts = np.full((1, teams), 10, dtype=np.uint16)
    if member_wins is None:
        member_wins = np.zeros((counts.shape[0], teams, 3), dtype=np.uint16)
    if scores is None:
        scores = [[0, 0, 0]] * teams
    return support_card_usage(np.array(owner_ids, dtype=np.int32), team_decks, np.array(styles, dtype=np.int8),
                              np.array(scores, dtype=np.int64),
                              member_wins, counts, fake_interval, member_top3)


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

    def test_pace_and_late_carriers_in_one_team_count_once_per_style_and_overall(self):
        counts = np.array([[10, 20]], dtype=np.uint16)
        member_wins = np.zeros((1, 2, 3), dtype=np.uint16)
        member_wins[0, 0] = [1, 2, 3]
        member_wins[0, 1] = [4, 0, 0]
        decks = [[[], [(30001, 4)], [(30001, 2)]], [[(30001, 0)], [], []]]
        styles = [[1, 2, 3], [2, 4, 6]]
        card = by_id(build([0, 1], decks, member_wins, counts, styles))[30001]
        self.assertEqual((card['teams'], card['runners'], card['teamExposures'], card['teamWins']), (2, 3, 30, 10))
        self.assertEqual(sorted(card['styles']), ['2', '3'])
        pace, late = card['styles']['2'], card['styles']['3']
        self.assertEqual((pace['teams'], pace['runners'], pace['owners']), (2, 2, 2))
        self.assertEqual((pace['teamExposures'], pace['teamWins'], pace['teamCI']), (30, 10, [10, 30]))
        self.assertEqual(pace['limitBreaks'], [1, 0, 0, 0, 1])
        self.assertEqual((late['teams'], late['runners'], late['teamExposures'], late['teamWins']), (1, 1, 10, 6))
        self.assertEqual(late['limitBreaks'], [0, 0, 1, 0, 0])

    def test_style_totals_use_runners_of_that_style_and_the_global_top_set(self):
        counts = np.full((1, 10), 100, dtype=np.uint16)
        member_wins = np.zeros((1, 10, 3), dtype=np.uint16)
        member_wins[0, 9, 0] = 90  # the single global top team; its only Late runner is member 2
        styles = [[1, 1, 2]] * 9 + [[2, 2, 3]]
        decks = [[[(30001, 4)], [], []]] * 10
        usage = build([0, 0, 1, 2, 3, 4, 5, 6, 7, 8], decks, member_wins, counts, styles)
        front, pace, late = (usage['styleTotals'][k] for k in ('1', '2', '3'))
        self.assertEqual(sorted(usage['styleTotals']), ['1', '2', '3'])
        self.assertEqual((front['teams'], front['owners'], front['runners'], front['runnersWithDeck']), (9, 8, 18, 9))
        self.assertEqual((front['topTeams'], front['topOwners']), (0, 0))
        self.assertEqual((pace['teams'], pace['runners'], pace['runnersWithDeck'], pace['topTeams']), (10, 11, 1, 1))
        self.assertEqual((late['teams'], late['runners'], late['runnersWithDeck'], late['topTeams'], late['topOwners']), (1, 1, 0, 1, 1))
        card = by_id(usage)[30001]
        self.assertEqual(card['styles']['2']['topOwners'], 1)
        self.assertEqual(card['styles']['1']['topOwners'], 0)

    def test_top3_counts_carrying_runners_overall_and_per_style(self):
        counts = np.array([[10, 10], [10, 10]], dtype=np.uint16)
        member_top3 = np.zeros((2, 2, 3), dtype=np.uint8)
        member_top3[0, 0] = [4, 3, 9]  # member 2 has no card
        member_top3[1, 0] = [2, 1, 0]
        member_top3[0, 1] = [0, 7, 0]
        decks = [[[(30001, 4)], [(30001, 4)], []], [[], [(30001, 4)], []]]
        styles = [[1, 2, 3], [4, 2, 6]]
        card = by_id(build([0, 1], decks, counts=counts, styles=styles, member_top3=member_top3))[30001]
        self.assertEqual((card['runnerTop3'], card['runnerExposures']), (4 + 3 + 2 + 1 + 7, 60))
        self.assertEqual(card['runnerTop3CI'], [17, 60])
        self.assertEqual((card['styles']['1']['runnerTop3'], card['styles']['1']['runnerExposures']), (6, 20))
        self.assertEqual((card['styles']['2']['runnerTop3'], card['styles']['2']['runnerExposures']), (11, 40))

    def test_top3_fields_are_absent_without_placements(self):
        card = by_id(build([0], [[[(30001, 4)], [], []]]))[30001]
        self.assertNotIn('runnerTop3', card)
        self.assertNotIn('runnerTop3CI', card)
        self.assertNotIn('runnerTop3', card['styles']['1'])

    def test_style_entries_carry_runner_stats_for_carry_share(self):
        member_wins = np.zeros((1, 1, 3), dtype=np.uint16)
        member_wins[0, 0] = [2, 5, 1]
        card = by_id(build([0], [[[(30001, 4)], [(30001, 4)], []]], member_wins=member_wins))[30001]
        self.assertEqual((card['individualWins'], card['teamWins']), (7, 8))
        self.assertEqual((card['styles']['2']['individualWins'], card['styles']['2']['runnerExposures']), (5, 10))
        self.assertEqual(card['styles']['2']['teamWins'], 8)

    def test_top_scorers_are_top_tenth_of_scored_runners_with_a_deck(self):
        # 10 eligible runners (deck + known score); the 30000 runner has no deck, unknown scores (0) never count.
        scores = [[20000 + 100 * t, 0, 30000 if t == 0 else 0] for t in range(10)]
        decks = [[[(30001, 4)], [(30001, 4)], []] for _ in range(10)]
        styles = [[1, 2, 3]] * 10
        usage = build(list(range(10)), decks, styles=styles, scores=scores)
        self.assertEqual(usage['topScorers']['minScore'], 20900)
        self.assertEqual(usage['totals']['topScorers'], 1)
        self.assertEqual(usage['totals']['scoredRunners'], 11)
        self.assertEqual(usage['styleTotals']['3']['scoredRunners'], 1)
        card = by_id(usage)[30001]
        self.assertEqual((card['topScorers'], card['scoredRunners'], card['scoreSum']), (1, 10, sum(range(20000, 21000, 100))))
        self.assertEqual(card['styles']['1']['topScorers'], 1)
        self.assertEqual((card['styles']['2']['scoredRunners'], card['styles']['2']['scoreSum']), (0, 0))

    def test_no_known_scores_means_no_top_scorers(self):
        usage = build([0], [[[(30001, 4)], [], []]])
        self.assertIsNone(usage['topScorers']['minScore'])
        self.assertEqual(by_id(usage)[30001]['topScorers'], 0)

    def test_debuffers_are_left_out_of_rank_score_stats(self):
        # The 99999 debuffer would top every ranking; it must not enter the set, counts or sums.
        scores = [[20000 + 100 * t, 0, 99999] for t in range(10)]
        decks = [[[(30001, 4)], [], [(30001, 4)]] for _ in range(10)]
        usage = build(list(range(10)), decks, styles=[[1, 2, 6]] * 10, scores=scores)
        self.assertEqual(usage['topScorers']['minScore'], 20900)
        self.assertEqual((usage['totals']['topScorers'], usage['totals']['scoredRunners']), (1, 10))
        self.assertEqual((usage['styleTotals']['6']['topScorers'], usage['styleTotals']['6']['scoredRunners']), (0, 0))
        card = by_id(usage)[30001]
        self.assertEqual((card['topScorers'], card['scoredRunners'], card['scoreSum']), (1, 10, sum(range(20000, 21000, 100))))
        debuffers = card['styles']['6']
        self.assertEqual((debuffers['runners'], debuffers['topScorers'], debuffers['scoredRunners'], debuffers['scoreSum']), (10, 0, 0, 0))


if __name__ == '__main__':
    unittest.main()
