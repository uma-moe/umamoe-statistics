"""Aggregate the completed SQLite study into private, dev-server-only SimData assets."""
import collections
import gzip
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import sys
import numpy as np
import os

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from resources import (
    is_debuffer_runner,
    load_cards_and_charas,
    load_skills,
    skill_points_cost,
)
from support_card_usage import SCHEMA_VERSION as SUPPORT_CARD_USAGE_SCHEMA, support_card_usage
from team_ids import is_hex64, legacy_team_id, stable_team_id

ROOT = Path(os.environ.get('CM20_RESULT_ROOT','tmp/cm20-publication-10m-20260916'))
OUT = Path(os.environ.get('CM20_OUTPUT_ROOT','tmp/cm20-local-preview'))
manifest = json.loads((ROOT/'manifest.json').read_text())
status = json.loads((ROOT/'remote-status.json').read_text())
assert status['state'] == 'done' and status['races_completed'] == manifest['races']
configured_budget = (os.environ.get('CM_FULL_BUDGET') or os.environ.get('CM20_FULL_BUDGET') or '').strip()
if configured_budget:
    expected_races = int(configured_budget)
    assert expected_races > 0 and manifest['races'] == expected_races
elif os.environ.get('CM20_ALLOW_SMALL_TEST') != '1':
    assert isinstance(manifest['races'], int) and manifest['races'] >= 1_000_000
if (ROOT/'submission.json').exists():
    assert status['input_sha256'] == json.loads((ROOT/'submission.json').read_text())['sha256']
sid = os.environ.get('CM20_SNAPSHOT_ID','cm20-local-' + status['result_sha256'][:12])
data_root = OUT/'data'/sid
card_info, catalog_cards, catalog_supports = load_cards_and_charas()
skills = load_skills()
db = sqlite3.connect(f"file:{(ROOT/'result.sqlite').resolve().as_posix()}?mode=ro", uri=True)
rows = db.execute('SELECT id,owner_index FROM teams ORDER BY id').fetchall()
team_count = len(rows)
assert team_count == manifest.get('selectedTeams', team_count)
def unwrap_source_record(record):
    """Accept both a capture record and the screening-catalog team wrapper."""
    if isinstance(record, dict) and isinstance(record.get('members'), list):
        return record
    sources = record.get('sources') if isinstance(record, dict) else None
    if not isinstance(sources, list) or not sources:
        raise ValueError('Team catalog metadata has neither members nor sources')
    source = sources[0]
    if not isinstance(source, dict) or not isinstance(source.get('members'), list):
        raise ValueError('Team catalog source is missing members')
    return source

assert unwrap_source_record({'members': []}) == {'members': []}
assert unwrap_source_record({'sources': [{'members': []}]}) == {'members': []}
sidecar_db_path=ROOT/'team-catalog.private.sqlite'
viewer_by_owner = {}
if sidecar_db_path.exists():
    catalog = sqlite3.connect(f"file:{sidecar_db_path.resolve().as_posix()}?mode=ro", uri=True)
    wanted = {r[0] for r in rows}
    viewer_by_owner = {int(owner_index): str(viewer_id)
        for owner_index, viewer_id in catalog.execute('SELECT owner_index,viewer_id FROM players')}
    metadata = {team_id: {'id': team_id, 'signature': signature, 'plannedAppearances': planned}
        for team_id, signature, planned in catalog.execute('SELECT id,signature,planned_appearances FROM teams') if team_id in wanted}
    def source_for(team_id):
        row=catalog.execute('SELECT metadata_json FROM team_sources WHERE team_id=? ORDER BY source_sequence LIMIT 1',(team_id,)).fetchone();assert row is not None
        return unwrap_source_record(json.loads(row[0]))
    assert set(metadata)==wanted
elif (ROOT/'team-catalog.private.json').exists():
    private = json.loads((ROOT/'team-catalog.private.json').read_text())
    viewer_by_owner = {int(p['ownerIndex']): str(p['viewerId']) for p in private.get('players', [])}
    metadata = {t['id']: t for t in private['teams']}
    def source_for(team_id): return unwrap_source_record(metadata[team_id])
else:
    catalog_path = Path(os.environ['SIMDATA_CATALOG_PATH'])
    catalog = sqlite3.connect(f"file:{catalog_path.resolve().as_posix()}?mode=ro", uri=True)
    wanted = {r[0] for r in rows}
    metadata = {team_id: {'id': team_id, 'signature': signature}
        for team_id, signature in catalog.execute('SELECT id,signature FROM teams') if team_id in wanted}
    def source_for(team_id):
        row = catalog.execute('SELECT metadata_json FROM teams WHERE id=?', (team_id,)).fetchone()
        assert row is not None
        return unwrap_source_record(json.loads(row[0]))
    assert set(metadata) == wanted
selection_path = ROOT/'selection.json'
selection = {t['id']: t for t in json.loads(selection_path.read_text())['teams']} if selection_path.exists() else {}
index = {r[0]: i for i,r in enumerate(rows)}
lookup = np.full(max(index)+1,-1,dtype=np.int32)
for key,value in index.items(): lookup[key] = value
owner_ids = np.array([r[1] for r in rows],dtype=np.int32)
cm_id = (os.environ.get('SIMDATA_CM_ID') or os.environ.get('CM_DAILY_CAMPAIGN') or 'cm20').strip()
hmac_key = (os.environ.get('CM_TEAM_ID_HMAC_KEY') or '').strip()
preserve_signature_id = os.environ.get('CM_PRESERVE_SIGNATURE_AS_TEAM_ID') == '1'
if hmac_key:
    public_ids = [
        stable_team_id(cm_id, viewer_by_owner[r[1]], metadata[r[0]]['signature'], hmac_key)
        for r in rows
    ]
elif preserve_signature_id:
    public_ids = [metadata[r[0]]['signature'] for r in rows]
    assert all(is_hex64(tid) for tid in public_ids), 'Preserved signature team IDs must be 64-char hex'
else:
    public_ids = [legacy_team_id(sid, r[0], metadata[r[0]]['signature']) for r in rows]
assert len(set(public_ids)) == len(public_ids), 'Duplicate public team IDs generated'
members = []
builds = []
build_map = {}
cards = {}
team_decks = []  # per team, per member: the real source deck as (support_card_id, limit_break)
collected = []
OUT.mkdir(parents=True,exist_ok=True)
private_path=OUT/'snapshot-inputs.private.sqlite'
if private_path.exists(): private_path.unlink()
private_db=sqlite3.connect(private_path)
private_db.executescript('PRAGMA journal_mode=DELETE; PRAGMA synchronous=OFF; CREATE TABLE builds(id INTEGER PRIMARY KEY,detail_json TEXT NOT NULL); CREATE TABLE lobby_inputs(team_id TEXT PRIMARY KEY,runners_json TEXT NOT NULL,cards_json TEXT NOT NULL);')
insert_build=private_db.cursor();insert_lobby=private_db.cursor()
grades = {i: 'GFEDCBAS'[i-1] for i in range(1,9)}
native_styles = {'Nige':1,'Senko':2,'Sashi':3,'Oikomi':4,'Oonige':5}
distance_index = int(os.environ.get('SIMDATA_DISTANCE_INDEX', '3'))
surface_index = int(os.environ.get('SIMDATA_SURFACE_INDEX', '0'))
assert 0 <= distance_index < 4 and 0 <= surface_index < 2
def debuff_skill(skill_id):
    return skills.get(skill_id,{}).get('is_debuff',False)
def is_debuffer(runner, score):
    return is_debuffer_runner(runner, score or 0, skills)
def effective_style(runner):
    native = native_styles[runner['running_style']]
    return 5 if native == 1 and any(s['skill_id'] == 202051 for s in runner['skills']) else native
def skill_points(skill_ids):
    return skill_points_cost(skill_ids, skills)

assert effective_style({'running_style':'Nige','skills':[{'skill_id':202051}]}) == 5
assert effective_style({'running_style':'Nige','skills':[]}) == 1
assert effective_style({'running_style':'Senko','skills':[{'skill_id':202051}]}) == 2
for ti,(team_id,owner) in enumerate(rows):
    runners_json = db.execute('SELECT runners_json FROM teams WHERE id=?',(team_id,)).fetchone()[0]
    runners = json.loads(runners_json)
    source_record = source_for(team_id)
    source = source_record['members']
    collected.append(source_record.get('collectedAt') or source_record.get('filename',''))
    team_members = []
    team_decks.append([[(d['support_card_id'],d.get('limit_break_count') or 0) for d in source[j]['deck']] for j in range(len(runners))])
    for j,r in enumerate(runners):
        s = source[j]
        card = s['card']; character = card//100
        racing_style = effective_style(r)
        style = 6 if (selection.get(team_id, {}).get('roles', [None]*3)[j] == 'debuffer' or (team_id not in selection and is_debuffer(r, s.get('score')))) else racing_style
        key = hashlib.sha256(json.dumps([card,style,r],sort_keys=True,separators=(',',':')).encode()).digest()
        if key not in build_map:
            bi = len(builds); build_map[key] = bi
            deck = [{'position':d['position'],'id':d['support_card_id'],'lb':d.get('limit_break_count') or 0,'exp':d.get('exp') or 0} for d in s['deck']]
            parents = []
            for p in s['parents']:
                if p.get('position_id') not in [10,11,12,20,21,22]: continue
                factors = [{'id':f['factor_id'],'level':f.get('level',0) or f['factor_id']%100} for f in p.get('factor_info_array',[]) if f.get('factor_id',0)>0]
                parents.append({'positionId':p['position_id'],'cardId':p['card_id'],'rank':p.get('rank',0),'factors':factors})
            learned_skill_ids=[k['skill_id'] for k in r['skills']]
            detail={'id':f'b{bi}','card':card,'chara':character,'style':style,'racingStyle':racing_style,
                'score':s['score'],'stats':[r['stats'][k] for k in ['speed','stamina','power','guts','wisdom']],
                'aptitudes':[grades[r['aptitudes']['distance'][distance_index]],grades[r['aptitudes']['ground'][surface_index]],grades[r['aptitudes']['running_style'][0 if r['running_style']=='Oonige' else native_styles[r['running_style']]-1]]],
                'fans':r['fan_count'],'wins':r['single_mode_win_count'],
                'skills':[[k['skill_id'],k['level']] for k in r['skills']], 'skillPoints':skill_points(learned_skill_ids),
                'trainedIds':[], 'deck':sorted(deck,key=lambda d:d['position']), 'parents':sorted(parents,key=lambda p:p['positionId'])}
            builds.append({k:detail[k] for k in ['id','card','chara','style','racingStyle','score']})
            insert_build.execute('INSERT INTO builds VALUES(?,?)',(bi,json.dumps(detail,separators=(',',':'))))
        team_members.append(build_map[key])
        cards[card] = card_info.get(card, {'chara':character,'name':str(character),'outfit':''})
    members.append(team_members)
    insert_lobby.execute('INSERT INTO lobby_inputs VALUES(?,?,?)',(public_ids[ti],runners_json,json.dumps([s['card'] for s in source],separators=(',',':'))))
    if ti and ti%5000==0: private_db.commit(); print(f'Indexed {ti:,} / {team_count:,} teams',flush=True)
if 'catalog' in globals(): catalog.close()
private_db.commit()
members = np.array(members,dtype=np.int32)
team_styles = np.array([[builds[b]['style'] for b in member] for member in members],dtype=np.int8)
team_cards = np.array([[builds[b]['card'] for b in member] for member in members],dtype=np.int32)
archetypes = np.array(['-'.join(map(str,sorted(styles))) for styles in team_styles])
R = manifest['races']; B = manifest.get('fullBalancedBlocks', 0)+int(manifest.get('tailRaces', 0)>0)
if not B: B = db.execute('SELECT COALESCE(MAX(block_id),-1)+1 FROM matchups').fetchone()[0]
player_count = manifest['players']
counts = np.zeros((B,team_count),dtype=np.uint16)
member_wins = np.zeros((B,team_count,3),dtype=np.uint16)
member_top3 = np.zeros((B,team_count,3),dtype=np.uint8)  # places 1-3; a team runs at most a few times per block
cross_wb=np.zeros((6,6,B,10),dtype=np.int32);cross_nb=np.zeros((6,6,B,10),dtype=np.int32);cross_rc=np.zeros((6,6,10),dtype=np.int64)
room_counts=np.zeros(1_000_000,dtype=np.int64);field_sum=np.zeros(6,dtype=np.int64);no_front=0
cursor = db.execute('SELECT id,team0,team1,team2,block_id,finishing_order FROM matchups ORDER BY id')
processed = 0
while chunk := cursor.fetchmany(100_000):
    ids = np.asarray([r[:5] for r in chunk],dtype=np.int32)
    assert np.array_equal(ids[:,0],np.arange(processed,processed+len(chunk)))
    loc = lookup[ids[:,1:4]]
    assert np.all(loc>=0)
    owners = owner_ids[loc]
    assert np.all((owners[:,0]!=owners[:,1])&(owners[:,0]!=owners[:,2])&(owners[:,1]!=owners[:,2]))
    order = np.frombuffer(b''.join(r[5] for r in chunk),dtype=np.uint8).reshape(-1,9)
    assert np.all(np.sort(order,axis=1)==np.arange(9)), 'Malformed finishing order'
    block = ids[:,4]
    np.add.at(counts,(np.repeat(block,3),loc.ravel()),1)
    winner = loc[np.arange(len(chunk)),order[:,0]//3]
    np.add.at(member_wins,(block,winner,order[:,0]%3),1)
    places=order[:,:3].astype(np.int64)
    np.add.at(member_top3,(np.repeat(block,3),loc[np.arange(len(chunk))[:,None],places//3].ravel(),(places%3).ravel()),1)
    styles = team_styles[loc].reshape(-1,9)
    field=np.stack([(styles==st).sum(axis=1) for st in range(1,7)],axis=1).astype(np.int8)
    winning_style=team_styles[winner,order[:,0]%3]
    encoded=(field.astype(np.int32)*np.array([1,10,100,1000,10000,100000],dtype=np.int32)).sum(axis=1)
    room_counts+=np.bincount(encoded,minlength=1_000_000);field_sum+=field.sum(axis=0);no_front+=int(np.sum((field[:,0]==0)&(field[:,4]==0)))
    b_min = int(block.min()); b_max = int(block.max()); b_span = b_max - b_min + 1
    local_block = (block - b_min).astype(np.int64)
    for subject in range(6):
        subject_entries=field[:,subject]; subject_wins=(winning_style==subject+1); present=subject_entries>0
        for other in range(6):
            joint=local_block*10+field[:,other]
            cross_wb[subject,other,b_min:b_max+1]+=np.bincount(joint,weights=subject_wins,minlength=b_span*10).reshape(b_span,10).astype(np.int32)
            cross_nb[subject,other,b_min:b_max+1]+=np.bincount(joint,weights=subject_entries,minlength=b_span*10).reshape(b_span,10).astype(np.int32)
            cross_rc[subject,other]+=np.bincount(field[:,other],weights=present,minlength=10).astype(np.int64)
    processed += len(chunk)
    if processed%1_000_000==0: print(f'Aggregated {processed:,} races',flush=True)
db.close()
assert processed==R
assert counts.max()<=np.iinfo(member_top3.dtype).max, 'member_top3 would overflow'
n = counts.sum(axis=0,dtype=np.int64)
mw = member_wins.sum(axis=0,dtype=np.int64)
w = mw.sum(axis=1)
assert n.sum()==R*3 and w.sum()==R and np.all(n>0) and np.all(w<=n)
for ti,row in enumerate(rows):
    planned = metadata[row[0]].get('plannedAppearances')
    if planned is not None: assert n[ti]==planned
owner_n = np.bincount(owner_ids,weights=n)
quotient,remainder = divmod(R*3,player_count)
assert np.all((owner_n==quotient)|(owner_n==quotient+1)) and (owner_n==quotient+1).sum()==remainder
team_wins = member_wins.sum(axis=2,dtype=np.uint16)
def interval(wb,nb):
    wins = int(wb.sum(dtype=np.int64)); total = int(nb.sum(dtype=np.int64))
    if not total: return [0,1]
    rate = wins/total; z = 1.95996398454; z2=z*z
    center=(rate+z2/(2*total))/(1+z2/total)
    radius=z*math.sqrt(rate*(1-rate)/total+z2/(4*total*total))/(1+z2/total)
    residual=wb-rate*nb
    cluster_se=math.sqrt(B/(B-1)*float(np.sum(residual*residual)))/total
    return [max(0,min(center-radius,rate-z*cluster_se)),min(1,max(center+radius,rate+z*cluster_se))]
def row(ix,mask=None):
    ix=np.asarray(ix,dtype=int)
    wb=team_wins[:,ix].sum(axis=1,dtype=np.int64); nb=counts[:,ix].sum(axis=1,dtype=np.int64)
    wn=int(wb.sum()); nn=int(nb.sum()); owners=len(set(owner_ids[ix].tolist()))
    result={'owners':owners,'teamExposures':nn,'teamWins':wn,'team':wn/nn if nn else 0,'teamAdjusted':wn/nn if nn else 0,'teamCI':interval(wb,nb),'teamPop':nn/(R*3)}
    if mask is not None:
        mm=mask[ix]
        iw=(member_wins[:,ix,:]*mm[None,:,:]).sum(axis=(1,2),dtype=np.int64)
        inn=(counts[:,ix]*mm.sum(axis=1)[None,:]).sum(axis=1,dtype=np.int64)
        wins=int(iw.sum()); entries=int(inn.sum())
        runner_ids=set(members[ix][mm].tolist())
        result.update(runners=len(runner_ids),runnerExposures=entries,individualWins=wins,individual=wins/entries if entries else 0,
            individualAdjusted=wins/entries if entries else 0,individualCI=interval(iw,inn),pop=entries/(R*9),winShare=wins/R)
    return result
names={1:'Front Runner',2:'Pace Chaser',3:'Late Surger',4:'End Closer',5:'Runaway',6:'Debuffer'}
short={1:'Front',2:'Pace',3:'Late',4:'End',5:'Runaway',6:'Debuffer'}
style_rows=[]; pairs=[]; contexts={}; arc_rows=[]
for st in range(1,7):
    mask=team_styles==st
    style_rows.append(dict(row(np.flatnonzero(mask.any(axis=1)),mask),style=st,name=names[st],key=f's:{st}'))
for arc in sorted(set(archetypes)):
    arc_rows.append(dict(row(np.flatnonzero(archetypes==arc)),key=arc,name=' / '.join(short[int(s)] for s in arc.split('-'))))
for card,st in sorted(set(zip(team_cards.ravel().tolist(),team_styles.ravel().tolist()))):
    mask=(team_cards==card)&(team_styles==st); ix=np.flatnonzero(mask.any(axis=1)); key=f'{card}:{st}'
    p=dict(row(ix,mask),key=key,card=card,style=st,**cards[card])
    style_entries=next(s['runnerExposures'] for s in style_rows if s['style']==st)
    p.update(stylePop=p['runnerExposures']/style_entries,evaluatedTeams=len(ix),evaluatedOwners=p['owners'])
    pairs.append(p)
    contexts[key]=[dict(row(ix[archetypes[ix]==arc],mask),key=arc,name=' / '.join(short[int(s)] for s in arc.split('-'))) for arc in sorted(set(archetypes[ix]))]
print('Finalizing room composition and saturation',flush=True)
cross={}; saturation={}
for subject in range(1,7):
    cross[str(subject)]={}
    for other in range(1,7):
        wb=cross_wb[subject-1,other-1];nb=cross_nb[subject-1,other-1];rc=cross_rc[subject-1,other-1]
        buckets=[]
        for x in range(10):
            entries=int(nb[:,x].sum(dtype=np.int64)); wins=int(wb[:,x].sum(dtype=np.int64)); races=int(rc[x])
            if entries: buckets.append({'x':x,'rate':wins/entries,'wins':wins,'entries':entries,'races':races,'ci':interval(wb[:,x],nb[:,x]),'supported':races>=.01*R})
        cross[str(subject)][str(other)]=buckets
    saturation[str(subject)]=cross[str(subject)][str(subject)]
rooms=[{'counts':[(int(key)//10**i)%10 for i in range(6)],'races':int(room_counts[key]),'frequency':int(room_counts[key])/R} for key in np.argsort(room_counts)[::-1][:12] if room_counts[key]]
def collected_at(source):
    if source.get('collectedAt'): return source['collectedAt']
    import re, datetime
    match=re.search(r'_(\d{10})\.json$',source.get('filename',''))
    return datetime.datetime.fromtimestamp(int(match.group(1)),datetime.timezone.utc).isoformat() if match else os.environ.get('SIMDATA_CAPTURED_AT','2026-09-19T00:00:00+00:00')
collected=[collected_at({'collectedAt': value}) if 'T' in value else collected_at({'filename': value}) for value in collected]
meta={'populationRaces':R,'populationOwners':player_count,'appearancesPerOwner':R*3/player_count,'populationBlocks':B,
    'window':os.environ.get('CM20_STUDY_DATE','16 September 2026'),'capturedThrough':max(collected)[:10], 'course':os.environ.get('SIMDATA_COURSE','CM20 · Nakayama 2,500 m · Turf'),
    'courseSurface':os.environ.get('SIMDATA_COURSE_SURFACE','Turf'),'courseDistance':os.environ.get('SIMDATA_COURSE_DISTANCE','Long'),'conditions':os.environ.get('SIMDATA_CONDITIONS','Good ground · Cloudy · Winter · Great mood'),
    'cumulativeSimulations':R,'evaluatedTeams':team_count,'evaluatedOwners':player_count,'debufferThreshold':20444,
    'minimumEvaluationPerTeam':int(n.min()),'screeningRaces':manifest.get('screeningRaces',int(os.environ.get('SIMDATA_SCREENING_RACES','1000000'))),'evaluationRaces':0,'baseEvaluationRaces':0,
    'performerObservations':R*3,'competitiveMixtureRaces':R,'competitiveMixtureTeamObservations':R*3,
    'analysisCorpus':'owner-weighted-competitive-mixture','sharedAnalysisCorpus':True}
def format_race_count(races):
    if races >= 1_000_000 and races % 100_000 == 0:
        millions = races / 1_000_000
        return f'{int(millions) if millions.is_integer() else f"{millions:.1f}"} million races'
    return f'{races:,} races'
snapshot={'schemaVersion':1,'snapshotId':sid,'cmId':os.environ.get('SIMDATA_CM_ID','cm20'),'raceInstanceId':manifest['setup']['race_instance_id'],'startTimeType':manifest['setup']['start_time_type'],
    'label':os.environ.get('CM20_SNAPSHOT_LABEL',f'CM20 · Local preview · {format_race_count(R)}'),'sourceSha256':status['result_sha256'],
    'engineSha256':'','engineIdentitySha256':hashlib.sha256((status['binary']+'\n'+status['resources']).encode()).hexdigest(),
    'engineProvenance':{'binary':status['binary'],'resources':status['resources']},'meta':meta,
    'supportCardUsage':{'schemaVersion':SUPPORT_CARD_USAGE_SCHEMA}}
support_cards=support_card_usage(owner_ids,team_decks,team_styles,member_wins,counts,interval,member_top3)
assert support_cards['totals']['teams']==team_count and all(sum(c['limitBreaks'])==c['runners'] for c in support_cards['cards'])
assert all(c['runnerExposures']<=R*9 and c['individualWins']<=c['runnerTop3']<=R*3 for c in support_cards['cards'])
assert int(member_top3.sum(dtype=np.int64))==R*3
summary={'meta':meta,'cards':cards,'styles':style_rows,'pairs':pairs,'archetypes':arc_rows,'saturation':saturation,
    'fieldSaturation':cross,'rooms':{'rows':rooms,'average':(field_sum/R).tolist(),'noDisplayedFront':no_front/R},
    'storage':{'performerIndex':'performers.json.gz','teamShards':True}}
assert sum(p['individualWins'] for p in pairs)==R and sum(p['runnerExposures'] for p in pairs)==R*9
assert sum(a['teamWins'] for a in arc_rows)==R and sum(a['teamExposures'] for a in arc_rows)==R*3
def write(name,value):
    path=data_root/name; path.parent.mkdir(parents=True,exist_ok=True)
    raw=(json.dumps({'snapshotId':sid,**value},ensure_ascii=False,separators=(',',':'))+'\n').encode()
    if name.endswith('.gz'): raw=gzip.compress(raw,compresslevel=6,mtime=0)
    path.write_bytes(raw)
compact={'format':3,'builds':[[b[k] for k in ['card','chara','style','racingStyle','score']] for b in builds],
    'teamIds':public_ids,'teams':[[int(owner_ids[i]),*map(int,members[i]),int(n[i]),*map(int,mw[i])] for i in range(team_count)]}
write('performers.json.gz',compact)
write('summary.json',summary)
write('support-cards.json',support_cards)
write('snapshot.json',snapshot)
coverage=collections.Counter((int(owner_ids[i]),*sorted(builds[b]['card']*10+builds[b]['style'] for b in members[i])) for i in range(team_count))
write('coverage.json',{'signatures':[[*key,count] for key,count in sorted(coverage.items())]})
for key,values in contexts.items(): write('characters/'+key.replace(':','-')+'.json',{'pair':key,'rows':values})
for start in range(0,team_count,256):
    details={}; skill_names={}; icons={}
    for i in range(start,min(start+256,team_count)):
        build_details=[json.loads(private_db.execute('SELECT detail_json FROM builds WHERE id=?',(int(b),)).fetchone()[0]) for b in members[i]]
        for b in build_details:
            for skill_id,_ in b['skills']:
                s=skills.get(skill_id,{})
                base=skills.get(skill_id-800000 if 900000<=skill_id<1000000 else skill_id,{})
                skill_names[skill_id]=s.get('name') or base.get('name') or str(skill_id)
                icons[skill_id]=base.get('icon_id') or s.get('icon_id',0)
        details[public_ids[i]]={'id':public_ids[i],'owner':{'id':f'p{owner_ids[i]}','names':[f'Player {owner_ids[i]+1}']},
            'members':build_details,'n':int(n[i]),'wins':int(w[i]),'memberWins':mw[i].tolist(),
            'ci':interval(team_wins[:,i],counts[:,i])}
    write(f'teams/{start//256}.json.gz',{'teams':details,'skills':skill_names,'skillIcons':icons})
write('editor-catalog.json',{'cards':catalog_cards,'skills':sorted(skills),'supportCards':catalog_supports})
OUT.mkdir(parents=True,exist_ok=True)
private_db.execute('CREATE TABLE metadata(key TEXT PRIMARY KEY,value_json TEXT NOT NULL)')
private_db.execute('INSERT INTO metadata VALUES(?,?)',('snapshot',json.dumps({'snapshotId':sid,'setup':manifest['setup'],'courseId':manifest.get('courseId',10506)},separators=(',',':'))))
private_db.commit();private_db.execute('PRAGMA optimize');private_db.close()
(OUT/'manifest.json').write_text(json.dumps({'schemaVersion':1,'snapshots':[snapshot]},indent=2)+'\n')
report={'snapshotId':sid,'races':R,'players':player_count,'teams':team_count,'builds':len(builds),'pairs':len(pairs),'supportCards':len(support_cards['cards']),
    'archetypes':len(arc_rows),'runnerExposures':sum(p['runnerExposures'] for p in pairs),'teamExposures':int(n.sum()),
    'wins':int(w.sum()),'allFinishOrdersValid':True,'ownerQuotasVerified':True,'sourceResultSha256':status['result_sha256'],
    'ciMethod':'envelope of Wilson and normal block-cluster residual interval', 'productionManifestUntouched':True}
(OUT/'validation.json').write_text(json.dumps(report,indent=2)+'\n')
print(json.dumps(report),flush=True)
