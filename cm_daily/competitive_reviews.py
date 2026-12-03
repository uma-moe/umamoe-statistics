"""Streamed competitive cap-pause review continuation; no publication writes.

First pass <=500k review races at 500/team. Competitive finalists receive
1000 extra paired races within another 500k. New-team screening uses the rest.
"""
import collections,contextlib,gzip,json,math,random,sqlite3
from artifact_lifecycle import local_result_status

def compact(value):return json.dumps(value,separators=(',',':'))

def input_teams(screen):
 """Verified results retain original input rows after transport retirement."""
 record=json.loads((screen/'submission.json').read_text())
 if (screen/'input-cleanup.json').exists():
  assert local_result_status(screen,record),'Retired input has no verified result'
  path=screen/'result.sqlite'
 else:path=screen/record['localFilename'].removesuffix('.gz')
 # Missing inputs must never silently create an empty database on retry.
 with contextlib.closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as source:
  return {r[0]:r for r in source.execute('SELECT id,runners_json,owner_index,idea_key,signature FROM teams')}

def ranking(value):
 gain=value['gain'];n=value['n'];discord=(value['candidateOnlyWins']+value['referenceOnlyWins'])/n
 return gain-1.645*math.sqrt(max(0,discord-gain*gain)/n)

def shortlist(values,budget=500_000):
 selected=[];references=set();spent=0
 for value in sorted((v for v in values if v['gain']>=-.01-1e-12),key=lambda v:(-ranking(v),-v['rate'],v['signature'])):
  ref=value['referenceId'];cost=1000 if ref in references else 2000
  if spent+cost>budget:continue
  selected.append(value);references.add(ref);spent+=cost
 return selected,spent

def evidence(screen,p):
 with sqlite3.connect(screen/'team-catalog.private.sqlite') as side:
  pairs=side.execute('SELECT r.team_id,r.reference_team_id,t.signature,t.owner_index,a.owner_index FROM paused_reviews r JOIN teams t ON t.id=r.team_id JOIN teams a ON a.id=r.reference_team_id').fetchall()
 ids={tid for row in pairs for tid in row[:2]};outcomes=collections.defaultdict(dict)
 with sqlite3.connect(screen/'result.sqlite') as sql:
  for tid,ctx,slot,order in sql.execute('SELECT focal_team,context_id,focal_slot,finishing_order FROM matchups ORDER BY id'):
   if tid not in ids:continue
   assert len(order)==9 and sorted(order)==list(range(9))
   assert ctx not in outcomes[tid];outcomes[tid][ctx]=order[0]//3==slot
 values=[]
 for candidate,reference,signature,owner,ref_owner in pairs:
  assert owner==ref_owner and len(outcomes[candidate])==len(outcomes[reference])==500
  a,b=outcomes[candidate],outcomes[reference];assert a.keys()==b.keys()
  co=sum(a[k] and not b[k] for k in a);ro=sum(b[k] and not a[k] for k in a)
  values.append({'candidateId':candidate,'referenceId':reference,'signature':signature,'ownerIndex':owner,
   'n':500,'rate':sum(a.values())/500,'referenceRate':sum(b.values())/500,'gain':(co-ro)/500,
   'candidateOnlyWins':co,'referenceOnlyWins':ro})
 return values

def prepare(p,root,state,screen,continuation_budget=500_000):
 folder=root/'screen-continuation';folder.mkdir(exist_ok=True)
 if (folder/'manifest.json').exists():return folder
 p.cleanup_generated(folder)
 source_manifest=p.read(screen/'manifest.json');chosen,cost=shortlist(evidence(screen,p),continuation_budget)
 assert source_manifest['pausedReview']['races']<=500_000
 with sqlite3.connect(screen/'team-catalog.private.sqlite') as side:
  players=dict(side.execute('SELECT owner_index,viewer_id FROM players'))
  reviews=side.execute('SELECT team_id,reference_team_id FROM paused_reviews').fetchall()
  quotas=dict(side.execute('SELECT id,focal_races FROM teams'))
 priors={str(v['viewerId']):v for v in p.read(root/'priors.json')['owners']}
 teams=input_teams(screen)
 paused={r[0] for r in reviews};review_ids={tid for row in reviews for tid in row}
 ordinary=sorted(tid for tid,n in quotas.items() if n and tid not in review_ids)
 # Calibration alone is not an excuse to spend an unused 500k on known anchors.
 if source_manifest.get('calibrationOnly'):ordinary=[]
 remaining=continuation_budget-cost if ordinary else 0
 totals={v['candidateId']:1000 for v in chosen}
 totals.update({v['referenceId']:1000 for v in chosen})
 for i,tid in enumerate(ordinary):totals[tid]=remaining//len(ordinary)+int(i<remaining%len(ordinary))
 budget=sum(totals.values());assert budget==cost+remaining<=500_000
 plan={'policy':'competitive-v1','races':budget,'reviewRaces':cost,'ordinaryRaces':remaining,
  'continuedCandidates':[v['candidateId'] for v in chosen],'challengers':len(chosen),
  'references':len({v['referenceId'] for v in chosen}),'racesPerContinuationTeam':1000,
  'firstPassInputSha256':p.read(screen/'submission.json')['sha256'],
  'firstPassResultSha256':p.read(screen/'remote-status.json')['result_sha256']}
 p.write(folder/'continuation-plan.json',plan)
 if not budget:p.write(folder/'manifest.json',plan);return folder
 name=p.remote_name(state,'screen-continuation').removesuffix('.gz');path=folder/name
 sql=sqlite3.connect(path);sql.executescript('''PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA cache_size=-16384;
 CREATE TABLE teams(id INTEGER PRIMARY KEY,runners_json TEXT NOT NULL,owner_index INTEGER NOT NULL,idea_key TEXT NOT NULL,signature TEXT NOT NULL);
 CREATE TABLE matchups(id INTEGER PRIMARY KEY,team0 INTEGER NOT NULL REFERENCES teams(id),team1 INTEGER NOT NULL REFERENCES teams(id),team2 INTEGER NOT NULL REFERENCES teams(id),seed INTEGER NOT NULL,course_id INTEGER NOT NULL,setup_json TEXT NOT NULL,gates BLOB NOT NULL,focal_team INTEGER NOT NULL REFERENCES teams(id),focal_slot INTEGER NOT NULL,context_id INTEGER NOT NULL);
 CREATE TABLE study_metadata(key TEXT PRIMARY KEY,value_json TEXT NOT NULL);''')
 sql.executemany('INSERT INTO teams VALUES(?,?,?,?,?)',teams.values());sql.commit()
 populations=collections.defaultdict(list)
 for row in teams.values():
  if row[0] not in paused:populations[row[2]].append(row)
 ideas={}
 for owner,rows in populations.items():
  previous=priors.get(str(players[owner]),{}).get('selectedSignatures',[])
  candidates=[r for r in rows if r[4] in previous] or rows
  groups=collections.defaultdict(list)
  for row in candidates:groups[row[3]].append(row[0])
  ideas[owner]=list(groups.values());assert ideas[owner]
 owners=sorted(populations);focal=collections.defaultdict(list)
 for tid,n in totals.items():
  if n:focal[teams[tid][2]].append(tid)
 # Stable seed tied to the frozen first-pass identity, distinct from first pass.
 seed=int(plan['firstPassInputSha256'][:8],16)^0xC0205002;rng=random.Random(seed)
 race=context=since_commit=0;setup=compact(source_manifest['setup'])
 for owner,tids in sorted(focal.items()):
  for round_index in range(max(totals[tid] for tid in tids)):
   a,b=rng.sample(owners,2)
   while owner in (a,b):a,b=rng.sample(owners,2)
   opponents=[rng.choice(rng.choice(ideas[a])),rng.choice(rng.choice(ideas[b]))]
   gates=list(range(1,10));rng.shuffle(gates);slot=round_index%3;race_seed=rng.randrange(-2**31,2**31)
   for tid in sorted(tids):
    if round_index>=totals[tid]:continue
    slots=opponents.copy();slots.insert(slot,tid)
    assert len({teams[t][2] for t in slots})==3
    sql.execute('INSERT INTO matchups VALUES(?,?,?,?,?,?,?,?,?,?,?)',(race,*slots,race_seed,source_manifest['courseId'],setup,bytes(gates),tid,slot,context))
    race+=1;since_commit+=1
    if since_commit>=10000:sql.commit();since_commit=0
   context+=1
 assert race==budget
 manifest={**plan,'stage':'prescreen-continuation','setup':source_manifest['setup'],'courseId':source_manifest['courseId'],'generatorSeed':seed}
 sql.execute('INSERT INTO study_metadata VALUES(?,?)',('manifest',compact(manifest)));sql.commit()
 assert sql.execute('PRAGMA integrity_check').fetchone()[0]=='ok';assert not sql.execute('PRAGMA foreign_key_check').fetchall()
 sql.close()
 with path.open('rb') as inp,gzip.open(str(path)+'.gz','wb',compresslevel=6) as out:
  while chunk:=inp.read(1024*1024):out.write(chunk)
 p.write(folder/'manifest.json',manifest)
 return folder

def merge(p,root,screen,continuation,status,second_status):
 folder=root/'screen-combined';folder.mkdir(exist_ok=True)
 if (folder/'manifest.json').exists():
  receipt=p.read(folder/'component-verification.json')
  assert receipt['firstResultSha256']==status['result_sha256']
  assert receipt['secondResultSha256']==(second_status or {}).get('result_sha256')
  return folder,p.read(folder/'remote-status.json')
 p.cleanup_generated(folder)
 manifest=p.read(screen/'manifest.json');plan=p.read(continuation/'continuation-plan.json')
 if second_status:
  p.check_engine_compatibility(root,status,second_status,'competitive-review')
 result=folder/'result.sqlite'
 with sqlite3.connect(screen/'result.sqlite') as src,sqlite3.connect(result) as dest:src.backup(dest,pages=256)
 with sqlite3.connect(result) as sql:
  sql.execute('PRAGMA cache_size=-16384')
  offset=sql.execute('SELECT coalesce(max(context_id),-1)+1 FROM matchups').fetchone()[0]
  if second_status:
   sql.execute('ATTACH DATABASE ? AS continuation',(str(continuation/'result.sqlite'),))
   columns=[r[1] for r in sql.execute('PRAGMA table_info(matchups)')]
   assert columns==[r[1] for r in sql.execute('PRAGMA continuation.table_info(matchups)')]
   # SQLite streams this copy internally. Only IDs/contexts are namespaced.
   expressions=[f'{c}+{manifest["races"]}' if c=='id' else f'{c}+{offset}' if c=='context_id' else c for c in columns]
   sql.execute(f'INSERT INTO matchups({",".join(columns)}) SELECT {",".join(expressions)} FROM continuation.matchups')
   sql.commit();sql.execute('DETACH DATABASE continuation')
  counts=dict(sql.execute('SELECT focal_team,count(*) FROM matchups GROUP BY focal_team'))
  appearances=dict(sql.execute('SELECT tid,count(*) FROM (SELECT team0 AS tid FROM matchups UNION ALL SELECT team1 FROM matchups UNION ALL SELECT team2 FROM matchups) GROUP BY tid'))
  total=sql.execute('SELECT count(*) FROM matchups').fetchone()[0]
  assert total==manifest['races']+plan['races']<=3_000_000
  assert sql.execute('SELECT min(id),max(id) FROM matchups').fetchone()==(0,total-1)
  assert sql.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
  sql.commit()
 with sqlite3.connect(screen/'team-catalog.private.sqlite') as src,sqlite3.connect(folder/'team-catalog.private.sqlite') as dest:src.backup(dest,pages=256)
 with sqlite3.connect(folder/'team-catalog.private.sqlite') as side:
  for tid,n in counts.items():side.execute('UPDATE teams SET focal_races=?,total_appearances=? WHERE id=?',(n,appearances.get(tid,0),tid))
  for tid, in side.execute('SELECT id FROM teams WHERE focal_races=0').fetchall():
   side.execute('UPDATE teams SET total_appearances=? WHERE id=?',(appearances.get(tid,0),tid))
  side.commit()
 # Publication checks original team identities. The actual matchup input rows
 # were hash-verified and compared individually by collect() for EACH stage.
 with sqlite3.connect(result) as src,sqlite3.connect(folder/'original.sqlite') as dest:
  dest.execute('CREATE TABLE teams(id INTEGER PRIMARY KEY,runners_json TEXT NOT NULL,owner_index INTEGER NOT NULL,idea_key TEXT NOT NULL,signature TEXT NOT NULL)')
  cursor=src.execute('SELECT id,runners_json,owner_index,idea_key,signature FROM teams ORDER BY id')
  while batch:=cursor.fetchmany(1000):dest.executemany('INSERT INTO teams VALUES(?,?,?,?,?)',batch)
  dest.commit()
 with result.open('rb') as inp,gzip.open(str(result)+'.gz','wb',compresslevel=1) as out:
  while chunk:=inp.read(1024*1024):out.write(chunk)
 merged_status={**status,'races_completed':total,'result_sha256':p.digest(str(result)+'.gz'),'compositeVerified':True,
  'engineComponents':[{'binary':s['binary'],'resources':s['resources'],'result_sha256':s['result_sha256']} for s in (status,second_status) if s]}
 merged_manifest={**manifest,'races':total,'pausedReview':{**manifest['pausedReview'],
  'policy':'competitive-v1','firstPassRaces':manifest['pausedReview']['races'],
  'continuationRaces':plan['reviewRaces'],'races':manifest['pausedReview']['races']+plan['reviewRaces'],
  'continuedCandidates':plan['continuedCandidates'],'maximumReturningTeamsPerPlayer':2}}
 p.write(folder/'remote-status.json',merged_status)
 p.write(folder/'submission.json',{'localFilename':'original.sqlite.gz','composite':True})
 p.write(folder/'component-verification.json',{'firstResultSha256':status['result_sha256'],
  'secondResultSha256':(second_status or {}).get('result_sha256'),
  'first':p.read(screen/'input-verification.json'),
  'second':p.read(continuation/'input-verification.json') if second_status else None,
  'allComponentInputRowsVerified':True,'contextOffset':offset,'races':total})
 # Last marker, so an interrupted merge is rebuilt rather than reused.
 p.write(folder/'manifest.json',merged_manifest)
 return folder,merged_status

def run(p,db,root,state,screen,status):
 continuation=prepare(p,root,state,screen)
 budget=p.read(continuation/'manifest.json')['races']
 second_status=p.collect(db,state,'screen-continuation',continuation) if budget else None
 return merge(p,root,screen,continuation,status,second_status)
