"""Per-support-card usage for one CM snapshot.

Built by build-cm20-local-preview.py on the same evaluated corpus as summary `pairs`,
then published as the immutable `support-cards` aggregate.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from typing import NotRequired, TypedDict

import numpy as np

SCHEMA_VERSION = 1
TOP_TEAM_FRACTION = 0.1
TOP_SCORER_FRACTION = 0.1
DEBUFFER_STYLE = 6
"""Debuffers build for blocking, not rank score, so they stay out of every rank-score stat."""
MAX_LIMIT_BREAK = 4
# Same Wilson z as /team-distribution (src/simdata/filter.rs), so "top teams" match its topDecile.
WILSON_Z = 1.959963984540054

Deck = Sequence[tuple[int, int]]
"""One runner's deck as (support_card_id, limit_break) pairs."""
Interval = Callable[[np.ndarray, np.ndarray], list[float]]
"""(wins per block, exposures per block) -> [lo, hi]; the preview script's interval()."""


class CarrierStats(TypedDict):
    """Usage, runner and team stats over the runners carrying a card (all of them, or one running style)."""
    owners: int
    teams: int
    runners: int
    limitBreaks: list[int]
    topOwners: int
    topScorers: int
    """Carrying runners in the global top-scorer set."""
    scoredRunners: int
    """Carrying non-debuffer runners with a known rank score; scoreSum is the sum of those scores."""
    scoreSum: int
    runnerExposures: int
    individualWins: int
    individualCI: list[float]
    runnerTop3: NotRequired[int]
    """Only when placements are known (result.sqlite finishing orders), with runnerTop3CI."""
    runnerTop3CI: NotRequired[list[float]]
    teamExposures: int
    teamWins: int
    teamCI: list[float]


class SupportCardRow(CarrierStats):
    id: int
    styles: dict[str, CarrierStats]
    """Keyed by analysis style (1..6, as in summary pairs); only styles with carrying runners."""


class SupportCardTotals(TypedDict):
    owners: int
    teams: int
    runners: int
    runnersWithDeck: int
    topTeams: int
    topOwners: int
    topScorers: int
    scoredRunners: int


class SupportCardUsage(TypedDict):
    schemaVersion: int
    topTeams: dict[str, str | float]
    topScorers: dict[str, str | float | None]
    totals: SupportCardTotals
    styleTotals: dict[str, SupportCardTotals]
    cards: list[SupportCardRow]


def wilson_lower(wins: np.ndarray, n: np.ndarray) -> np.ndarray:
    """Plain Wilson 95% lower bound per team; 0 for teams without races."""
    n = n.astype(np.float64)
    safe = np.where(n > 0, n, 1)
    p = wins / safe
    z2 = WILSON_Z * WILSON_Z
    lower = (p + z2 / (2 * safe) - WILSON_Z * np.sqrt((p * (1 - p) + z2 / (4 * safe)) / safe)) / (1 + z2 / safe)
    return np.where(n > 0, lower, 0.0)


def top_team_mask(team_wins: np.ndarray, team_n: np.ndarray) -> np.ndarray:
    """Top ceil(10%) of teams by Wilson lower bound, ties broken by observed rate then team order."""
    count = len(team_n)
    k = math.ceil(count * TOP_TEAM_FRACTION)
    rate = np.divide(team_wins, team_n, out=np.zeros(count), where=team_n > 0)
    # lexsort sorts by the last key first; negate for descending.
    order = np.lexsort((np.arange(count), -rate, -wilson_lower(team_wins, team_n)))
    mask = np.zeros(count, dtype=bool)
    mask[order[:k]] = True
    return mask


Carrier = tuple[int, int, int]
"""(team index, member index, limit break) of one runner carrying a card."""


def top_scorer_mask(scores: np.ndarray, eligible: np.ndarray) -> np.ndarray:
    """Top ceil(10%) of eligible runners by rank score, ties broken by team then member order."""
    flat = np.flatnonzero(eligible.ravel())
    k = math.ceil(len(flat) * TOP_SCORER_FRACTION)
    order = flat[np.lexsort((flat, -scores.ravel()[flat]))]
    mask = np.zeros(scores.size, dtype=bool)
    mask[order[:k]] = True
    return mask.reshape(scores.shape)


def support_card_usage(
    owner_ids: np.ndarray,
    team_decks: Sequence[Sequence[Deck]],
    team_styles: np.ndarray,
    member_scores: np.ndarray,
    member_wins: np.ndarray,
    counts: np.ndarray,
    interval: Interval,
    member_top3: np.ndarray | None = None,
) -> SupportCardUsage:
    """Aggregate deck usage per support card, overall and per running style.

    owner_ids:   (T,) owner index per evaluated team.
    team_decks:  per team, per member, the runner's real source deck. This is not the deduplicated
                 build: two runners that differ only in deck both count.
    team_styles: (T, 3) analysis style per member (1..6, as summary pairs).
    member_scores: (T, 3) rank score per member; 0 means unknown. Debuffers (style 6) are never scored.
    member_wins: (B, T, 3) wins per block, team and member.
    counts:      (B, T) team exposures per block.
    member_top3: (B, T, 3) places 1-3 per block, team and member; None when placements are unknown,
                 which leaves the runnerTop3 fields out.
    Rates are summed wins / summed exposures, never averages of per-team rates. Team stats count each
    carrying team once, like `team` in summary pairs; individual stats only count the carrying runners.
    Top teams and top scorers are global sets; style splits never re-rank them.
    """
    team_count = len(owner_ids)
    assert len(team_decks) == team_count and team_styles.shape == member_scores.shape == (team_count, 3)
    assert member_wins.shape[1:] == (team_count, 3) and counts.shape[1] == team_count
    assert member_top3 is None or member_top3.shape == member_wins.shape

    team_n = counts.sum(axis=0, dtype=np.int64)
    team_wins = member_wins.sum(axis=(0, 2), dtype=np.int64)
    top = top_team_mask(team_wins, team_n)
    has_deck = np.zeros((team_count, 3), dtype=bool)

    # card -> carrying runners; a card listed twice in one deck counts once.
    carriers: dict[int, list[Carrier]] = {}
    for ti, members in enumerate(team_decks):
        assert len(members) == 3, 'Every evaluated team has three runners'
        for mi, deck in enumerate(members):
            has_deck[ti, mi] = bool(deck)
            seen: set[int] = set()
            for card, lb in deck:
                assert 0 <= lb <= MAX_LIMIT_BREAK, f'Limit break out of range: {card}/{lb}'
                if card in seen:
                    continue
                seen.add(card)
                carriers.setdefault(card, []).append((ti, mi, lb))

    scored = (member_scores > 0) & (team_styles != DEBUFFER_STYLE)
    top_scorer = top_scorer_mask(member_scores, has_deck & scored)

    def totals(runner_mask: np.ndarray) -> SupportCardTotals:
        """Base counts over the runners in runner_mask (T, 3) and the teams holding them."""
        teams = runner_mask.any(axis=1)
        return {
            'owners': len(set(owner_ids[teams].tolist())),
            'teams': int(teams.sum()),
            'runners': int(runner_mask.sum()),
            'runnersWithDeck': int((runner_mask & has_deck).sum()),
            'topTeams': int((teams & top).sum()),
            'topOwners': len(set(owner_ids[teams & top].tolist())),
            'topScorers': int((runner_mask & top_scorer).sum()),
            'scoredRunners': int((runner_mask & scored).sum()),
        }

    def carrier_stats(entries: Sequence[Carrier]) -> CarrierStats:
        """Stats over the given carriers."""
        teams = np.array(sorted({ti for ti, _, _ in entries}), dtype=np.int64)
        local = {int(t): i for i, t in enumerate(teams)}
        mask = np.zeros((len(teams), 3), dtype=bool)
        limit_breaks = [0] * (MAX_LIMIT_BREAK + 1)
        for ti, mi, lb in entries:
            mask[local[ti], mi] = True
            limit_breaks[lb] += 1
        wins_by_block = (member_wins[:, teams, :] * mask[None]).sum(axis=(1, 2), dtype=np.int64)
        exposures_by_block = (counts[:, teams].astype(np.int64) * mask.sum(axis=1)[None]).sum(axis=1)
        team_wins_by_block = member_wins[:, teams, :].sum(axis=(1, 2), dtype=np.int64)
        team_exposures_by_block = counts[:, teams].sum(axis=1, dtype=np.int64)
        stats: CarrierStats = {
            'owners': len(set(owner_ids[teams].tolist())),
            'teams': len(teams),
            'runners': len(entries),
            'limitBreaks': limit_breaks,
            'topScorers': sum(bool(top_scorer[ti, mi]) for ti, mi, _ in entries),
            'scoredRunners': sum(bool(scored[ti, mi]) for ti, mi, _ in entries),
            'scoreSum': sum(int(member_scores[ti, mi]) for ti, mi, _ in entries if scored[ti, mi]),
            'topOwners': len(set(owner_ids[teams[top[teams]]].tolist())),
            'runnerExposures': int(exposures_by_block.sum()),
            'individualWins': int(wins_by_block.sum()),
            'individualCI': interval(wins_by_block, exposures_by_block),
            'teamExposures': int(team_exposures_by_block.sum()),
            'teamWins': int(team_wins_by_block.sum()),
            'teamCI': interval(team_wins_by_block, team_exposures_by_block),
        }
        if member_top3 is not None:
            top3_by_block = (member_top3[:, teams, :] * mask[None]).sum(axis=(1, 2), dtype=np.int64)
            stats['runnerTop3'] = int(top3_by_block.sum())
            stats['runnerTop3CI'] = interval(top3_by_block, exposures_by_block)
        return stats

    cards: list[SupportCardRow] = []
    for card, entries in carriers.items():
        by_style: dict[int, list[Carrier]] = {}
        for entry in entries:
            by_style.setdefault(int(team_styles[entry[0], entry[1]]), []).append(entry)
        cards.append({
            'id': int(card),
            **carrier_stats(entries),
            'styles': {str(style): carrier_stats(style_entries) for style, style_entries in sorted(by_style.items())},
        })
    cards.sort(key=lambda c: (-c['owners'], -c['runners'], c['id']))

    return {
        'schemaVersion': SCHEMA_VERSION,
        'topTeams': {
            'fraction': TOP_TEAM_FRACTION,
            'definition': 'Top 10% of evaluated teams by Wilson 95% lower bound of team win rate',
        },
        'topScorers': {
            'fraction': TOP_SCORER_FRACTION,
            'minScore': int(member_scores[top_scorer].min()) if top_scorer.any() else None,
            'definition': 'Top 10% of non-debuffer runners with a deck and a known rank score, by rank score',
        },
        'totals': totals(np.ones((team_count, 3), dtype=bool)),
        'styleTotals': {str(int(style)): totals(team_styles == style) for style in np.unique(team_styles)},
        'cards': cards,
    }
