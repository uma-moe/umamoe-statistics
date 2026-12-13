"""Per-support-card usage for one CM snapshot.

Built by build-cm20-local-preview.py on the same evaluated corpus as summary `pairs`,
then published as the immutable `support-cards` aggregate.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from typing import TypedDict

import numpy as np

SCHEMA_VERSION = 1
TOP_TEAM_FRACTION = 0.1
MAX_LIMIT_BREAK = 4
# Same Wilson z as /team-distribution (src/simdata/filter.rs), so "top teams" match its topDecile.
WILSON_Z = 1.959963984540054

Deck = Sequence[tuple[int, int]]
"""One runner's deck as (support_card_id, limit_break) pairs."""
Interval = Callable[[np.ndarray, np.ndarray], list[float]]
"""(wins per block, exposures per block) -> [lo, hi]; the preview script's interval()."""


class SupportCardRow(TypedDict):
    id: int
    owners: int
    teams: int
    runners: int
    limitBreaks: list[int]
    topOwners: int
    runnerExposures: int
    individualWins: int
    individualCI: list[float]
    teamExposures: int
    teamWins: int
    teamCI: list[float]


class SupportCardTotals(TypedDict):
    owners: int
    teams: int
    runners: int
    runnersWithDeck: int
    topTeams: int
    topOwners: int


class SupportCardUsage(TypedDict):
    schemaVersion: int
    topTeams: dict[str, str | float]
    totals: SupportCardTotals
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


def support_card_usage(
    owner_ids: np.ndarray,
    team_decks: Sequence[Sequence[Deck]],
    member_wins: np.ndarray,
    counts: np.ndarray,
    interval: Interval,
) -> SupportCardUsage:
    """Aggregate deck usage per support card.

    owner_ids:   (T,) owner index per evaluated team.
    team_decks:  per team, per member, the runner's real source deck. This is not the deduplicated
                 build: two runners that differ only in deck both count.
    member_wins: (B, T, 3) wins per block, team and member.
    counts:      (B, T) team exposures per block.
    Rates are summed wins / summed exposures, never averages of per-team rates. Team stats count each
    carrying team once, like `team` in summary pairs; individual stats only count the carrying runners.
    """
    team_count = len(owner_ids)
    assert len(team_decks) == team_count and member_wins.shape[1:] == (team_count, 3) and counts.shape[1] == team_count

    team_n = counts.sum(axis=0, dtype=np.int64)
    team_wins = member_wins.sum(axis=(0, 2), dtype=np.int64)
    top = top_team_mask(team_wins, team_n)

    # card -> [(team, member, lb)]; a card listed twice in one deck counts once.
    carriers: dict[int, list[tuple[int, int, int]]] = {}
    runners_with_deck = 0
    for ti, members in enumerate(team_decks):
        assert len(members) == 3, 'Every evaluated team has three runners'
        for mi, deck in enumerate(members):
            runners_with_deck += bool(deck)
            seen: set[int] = set()
            for card, lb in deck:
                assert 0 <= lb <= MAX_LIMIT_BREAK, f'Limit break out of range: {card}/{lb}'
                if card in seen:
                    continue
                seen.add(card)
                carriers.setdefault(card, []).append((ti, mi, lb))

    cards: list[SupportCardRow] = []
    for card, entries in carriers.items():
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
        cards.append({
            'id': int(card),
            'owners': len(set(owner_ids[teams].tolist())),
            'teams': len(teams),
            'runners': len(entries),
            'limitBreaks': limit_breaks,
            'topOwners': len(set(owner_ids[teams[top[teams]]].tolist())),
            'runnerExposures': int(exposures_by_block.sum()),
            'individualWins': int(wins_by_block.sum()),
            'individualCI': interval(wins_by_block, exposures_by_block),
            'teamExposures': int(team_exposures_by_block.sum()),
            'teamWins': int(team_wins_by_block.sum()),
            'teamCI': interval(team_wins_by_block, team_exposures_by_block),
        })
    cards.sort(key=lambda c: (-c['owners'], -c['runners'], c['id']))

    return {
        'schemaVersion': SCHEMA_VERSION,
        'topTeams': {
            'fraction': TOP_TEAM_FRACTION,
            'definition': 'Top 10% of evaluated teams by Wilson 95% lower bound of team win rate',
        },
        'totals': {
            'owners': len(set(owner_ids.tolist())),
            'teams': team_count,
            'runners': team_count * 3,
            'runnersWithDeck': runners_with_deck,
            'topTeams': int(top.sum()),
            'topOwners': len(set(owner_ids[top].tolist())),
        },
        'cards': cards,
    }
