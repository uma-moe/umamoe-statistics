"""Compute and verify public player counts inside the snapshot publication transaction."""
import pathlib
import re
from psycopg2.extras import Json


def usage_required(snapshot_id):
    if bool(re.fullmatch(r'cm20-\d{4}-\d{2}-\d{2}', snapshot_id)):
        return snapshot_id >= 'cm20-2026-10-02'
    m = re.fullmatch(r'cm(\d+)-\d{4}-\d{2}-\d{2}', snapshot_id)
    return bool(m and int(m.group(1)) >= 21)


def validate_usage(data):
    total = data['totalPlayers']
    assert isinstance(total, int) and total > 0, 'Empty best-team population'
    assert sum(data['archetypes'].values()) == total, 'Archetype player total mismatch'
    assert sum(p['players'] for p in data['pairs']) == 3 * total, 'Best teams must contain three Umas'
    seen = set()
    for pair in data['pairs']:
        key = (pair['card'], pair['style'])
        assert key not in seen, 'Duplicate Uma/style counts'
        seen.add(key)
        assert 0 < pair['players'] <= total
        assert sum(n for k, n in data['contexts'].items() if k.startswith(f"{pair['card']}:{pair['style']}/")) == pair['players'], 'Uma context total mismatch'
    skills = {(s['id'], s['style']): s['players'] for s in data['skills']}
    assert len(skills) == len(data['skills']), 'Duplicate skill/style counts'
    for (skill, style), count in skills.items():
        assert 0 < count <= skills[(skill, 0)] <= total, 'Invalid deduplicated skill player counts'
    if 'allTeamCounts' in data:
        all_teams=data['allTeamCounts'];assert all_teams['totalPlayers']>=total
        counts={(p['card'],p['style']):p['players'] for p in all_teams['pairs']}
        assert len(counts)==len(all_teams['pairs'])
        for (card,style),count in counts.items():
            assert 0<count<=all_teams['cardPlayers'][str(card)]<=all_teams['totalPlayers']
        for pair in data['pairs']:
            assert counts.get((pair['card'],pair['style']),0)>=pair['players']


def all_team_usage(cursor,snapshot_id,sql_path):
    cursor.execute(pathlib.Path(sql_path).read_text().replace('$1','%s'),(snapshot_id,))
    result={'totalPlayers':0,'pairs':[],'cardPlayers':{}}
    for card,chara,style,players in cursor.fetchall():
        if card is None:result['totalPlayers']=players
        elif style is None:result['cardPlayers'][str(card)]=players
        else:result['pairs'].append(dict(card=card,chara=chara,style=style,players=players))
    return result


def precompute_player_usage(cursor, snapshot_id, sql_path=None):
    sql = pathlib.Path(sql_path or pathlib.Path(__file__).with_name('player-usage.sql')).read_text().replace('$1', '%s')
    cursor.execute(sql, (snapshot_id,) * sql.count('%s'))
    columns = [c[0] for c in cursor.description]
    rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
    data = {'schemaVersion': 1, 'snapshotId': snapshot_id,
            'totalPlayers': int(rows[0]['total_players']), **rows[0]['cohort'],
            'pairs': [{k: int(row[k]) for k in ('card', 'chara', 'style', 'players')}
                      for row in rows if row['card'] is not None]}
    data['allTeamCounts']=all_team_usage(cursor,snapshot_id,pathlib.Path(sql_path or pathlib.Path(__file__).with_name('player-usage.sql')).with_name('all-team-usage.sql'))
    validate_usage(data)
    cursor.execute("INSERT INTO simulation_aggregate_payloads(snapshot_id,aggregate_key,payload) VALUES(%s,'uma-usage',%s) ON CONFLICT DO NOTHING", (snapshot_id, Json(data)))
    cursor.execute("SELECT payload FROM simulation_aggregate_payloads WHERE snapshot_id=%s AND aggregate_key='uma-usage'", (snapshot_id,))
    assert cursor.fetchone()[0] == data, 'Stored usage aggregate differs from verified result'
    print(f"Verified best-team usage for {snapshot_id}: {data['totalPlayers']} players", flush=True)
    return data
