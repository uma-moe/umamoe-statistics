"""Private, resumable CM20 daily pipeline. Credentials are environment-only.

No publication or remote cleanup occurs before all full-run outcomes are verified.
SQLite schedules/results are ephemeral; compact daily datasets are permanent.
"""
from __future__ import annotations
import argparse, contextlib, datetime as dt, gzip, hashlib, json, os, pathlib, re
import secrets, shutil, signal, sqlite3, subprocess, time, tempfile
import psycopg2
from psycopg2.extras import Json, execute_values

PKG_ROOT = pathlib.Path(__file__).resolve().parent
import sys
if str(PKG_ROOT) not in sys.path:
 sys.path.insert(0, str(PKG_ROOT))

from player_usage import precompute_player_usage, usage_required
from campaigns import CAMPAIGNS, campaign_environment, campaign_root, snapshot_base
from engine_provenance import check_engine_compatibility as _check_engine_compatibility
from artifact_lifecycle import local_result_status,retire_verified_transport,publication_checkpoint,retire_consumed_screening,selection_checkpoint,retire_selected_screening
from catalogue_retention import retire_catalogues
from lobby_ingest import ingest_campaign, postgres_lobby_tables_available, stream_postgres_captures
from resources import fetch_and_freeze, load_skills, recompute_public_data_skill_points, verify_resource_bundle
from storagebox import get_storagebox
from r2_publish import publish_snapshot_assets, publish_usage_and_activate_manifest
from team_ids import (
 TEAM_ID_SCHEME_HMAC_V2,
 ensure_campaign_team_id_key,
 ensure_campaign_team_id_key_cursor,
 legacy_team_id,
 stable_team_id,
 sync_team_aliases,
)

HERE = PKG_ROOT / 'tools'
CAMPAIGN = os.environ.get('CM_DAILY_CAMPAIGN','cm22')
CONFIG = CAMPAIGNS[CAMPAIGN]
STATE_ROOT = campaign_root(CAMPAIGN)
NODE = os.environ.get('CM20_NODE') or shutil.which('node') or 'node'
POLICY = 'cm20-paired-racing-v8-gap-retire-1pp-cap3-competitive-two-stage-3m-20261005'
DEFAULT_FULL_BUDGET = 30_000_000
BENCH_INTERVAL_BUFFER = .01
MAX_RETAINED_TEAMS_PER_OWNER = 3
LEGACY_MAX_RETAINED_TEAMS_PER_OWNER = 4
ZERO_WIN_REASON = 'zero wins in full publication run'
WEAK_POOL_REASON = '95% upper win-rate bound below 1.0%; no wins outside closed weak pool'
def configured_full_budget():
 raw=(os.environ.get('CM_FULL_BUDGET') or os.environ.get('CM20_FULL_BUDGET') or '').strip()
 if not raw:return DEFAULT_FULL_BUDGET
 value=int(raw)
 assert value>0,f'CM_FULL_BUDGET/CM20_FULL_BUDGET must be positive, got {raw!r}'
 return value
def expected_full_races(state,fallback=None):
 races=state.get('fullBudget') or state.get('jobs',{}).get('full',{}).get('races') or fallback
 assert isinstance(races,int) and not isinstance(races,bool) and races>0,f'Invalid full race budget: {races!r}'
 return races
def format_race_count(races):
 if races>=1_000_000 and races%100_000==0:
  millions=races/1_000_000
  return f'{int(millions) if millions.is_integer() else f"{millions:.1f}"} million races'
 return f'{races:,} races'
def _campaign_num(campaign):
 m = re.fullmatch(r'cm(\d+)', campaign or CAMPAIGN)
 return int(m.group(1)) if m else 0
def final_exclusion_reason(reason,campaign=None):
 return reason=='95% interval separated from leader by more than 1 percentage point' or (
  _campaign_num(campaign) >= 21 and reason in (ZERO_WIN_REASON,WEAK_POOL_REASON))
class TerminalFailure(RuntimeError):pass
class GracefulShutdown(BaseException):pass
_shutdown_signal=None
def is_signal_exit(returncode): return returncode<0 or returncode in (130,137,143)
def _install_signal_handlers():
 global _shutdown_signal
 _shutdown_signal=None
 def _handle(signum,_frame):
  global _shutdown_signal
  _shutdown_signal=signum
  raise GracefulShutdown(signum)
 for name in ('SIGTERM','SIGINT'):
  sig=getattr(signal,name,None)
  if sig is not None:signal.signal(sig,_handle)
def _run_subprocess(cmd,*,cwd=None,env=None):
 proc=subprocess.Popen(cmd,cwd=cwd,env=env)
 try:
  rc=proc.wait()
 except BaseException:
  if proc.poll() is None:
   try:proc.terminate()
   except OSError:pass
   try:proc.wait(timeout=15)
   except subprocess.TimeoutExpired:
    proc.kill();proc.wait()
  raise
 if rc!=0:
  if _shutdown_signal is not None or is_signal_exit(rc):
   raise GracefulShutdown(_shutdown_signal or rc)
  raise subprocess.CalledProcessError(rc,cmd)
def _clean_stale_partials(folder):
 folder=pathlib.Path(folder)
 if not folder.exists():return 0
 removed=0
 for path in folder.rglob('*'):
  if not path.is_symlink() and path.is_file() and (path.name.endswith('.partial') or '.tmp-' in path.name):
   path.unlink(missing_ok=True);removed+=1
 return removed
def read(p): return json.loads(pathlib.Path(p).read_text(encoding='utf-8'))
def write(p,v):
 p=pathlib.Path(p);p.parent.mkdir(parents=True,exist_ok=True)
 temp=p.with_name(p.name+'.partial');temp.write_text(json.dumps(v,ensure_ascii=False,separators=(',',':'))+'\n',encoding='utf-8');temp.replace(p)
def digest(p):
 with pathlib.Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def identity(status): return hashlib.sha256((status['binary']+'\n'+status['resources']).encode()).hexdigest()

def _public_team_id(state,sid,team_id,viewer_id,signature,hmac_key=None):
 if state.get('teamIdScheme')==TEAM_ID_SCHEME_HMAC_V2:
  assert hmac_key,'Campaign HMAC key is required for hmac-v2 team IDs'
  return stable_team_id(CAMPAIGN,str(viewer_id),signature,hmac_key)
 return legacy_team_id(sid,team_id,signature)

def check_engine_compatibility(root,first,second,stage):
 return _check_engine_compatibility(root,first,second,stage,TerminalFailure)
def activate_cm20_snapshot(cursor,snapshot_id):
 assert re.fullmatch(CAMPAIGN+r'-\d{4}-\d{2}-\d{2}',snapshot_id),f'Daily {CAMPAIGN.upper()} snapshot ID required'
 if usage_required(snapshot_id):
  cursor.execute("SELECT 1 FROM simulation_aggregate_payloads WHERE snapshot_id=%s AND aggregate_key='uma-usage'",(snapshot_id,))
  assert cursor.fetchone(),'Verified player usage is required before activation'
 cursor.execute(f"UPDATE simulation_snapshots SET enabled=(snapshot_id=%s) WHERE public_metadata->>'cmId'='{CAMPAIGN}' AND enabled IS DISTINCT FROM (snapshot_id=%s)",(snapshot_id,snapshot_id))
def connect():
 dsn = os.environ.get('CM_DATABASE_URL') or os.environ.get('CM20_DATABASE_URL') or os.environ['DATABASE_URL']
 return psycopg2.connect(dsn,application_name=CAMPAIGN+'-daily',options="-c search_path=cm_analytics,public",keepalives=1,keepalives_idle=30,keepalives_interval=10,keepalives_count=3)
def policy_hash(resource_sha=None):
 sha = resource_sha or os.environ.get('CM_RESOURCE_BUNDLE_SHA256') or ''
 if not sha and os.environ.get('CM_RESOURCES_DIR'):
  sha = digest(pathlib.Path(os.environ['CM_RESOURCES_DIR']) / 'bundle-manifest.json')
 return hashlib.sha256((POLICY+sha).encode()).hexdigest()

def publication_selection(values,max_retained=MAX_RETAINED_TEAMS_PER_OWNER):
 """Select next-day signatures from conservative full-run intervals.

 A signature is final-benched when its upper 95% bound trails the leader's
 lower bound by more than one percentage point.  The daily retention cap applies
 are retained, ranked by lower bound and then observed rate.
 """
 ranked=sorted(values,key=lambda v:(v['ci'][0],v['rate'],v['signature']),reverse=True)
 assert ranked
 leader=ranked[0]
 eligible=[v for v in ranked if leader['ci'][0]-v['ci'][1]<=BENCH_INTERVAL_BUFFER+1e-12]
 retained=eligible if max_retained is None else eligible[:max_retained]
 selected={v['signature'] for v in retained}
 benched=[]
 for rank,value in enumerate(ranked,1):
  if value['signature'] in selected:continue
  interval_gap=leader['ci'][0]-value['ci'][1]
  reason=('retained-team cap' if value in eligible else '95% interval separated from leader by more than 1 percentage point')
  benched.append({**value,'reason':reason,'rankByLowerBound':rank,'leaderSignature':leader['signature'],
                  'leaderLower95':leader['ci'][0],'intervalGap':interval_gap})
 return [v['signature'] for v in retained],benched
def run(script,args=(),**env):
 tools=pathlib.Path(os.environ.get('CM20_FROZEN_TOOL_ROOT',str(HERE)))
 target = tools / script
 if not target.exists():
  target = HERE / script
 _run_subprocess([NODE,str(target),*map(str,args)],cwd=PKG_ROOT,env={**os.environ,**campaign_environment(CAMPAIGN),**{k:str(v) for k,v in env.items()}})
def safe_workspace(p):
 p=pathlib.Path(p).resolve()
 if not p.is_relative_to(STATE_ROOT/'runs') or p==STATE_ROOT/'runs':raise ValueError('Unsafe workspace')
 return p
def cleanup_generated(root):
 root=safe_workspace(root)
 for p in root.rglob('*'):
  if p.is_file() and (p.name.endswith(('.sqlite','.sqlite.gz','.sqlite.partial','.sqlite.gz.partial','.sqlite-journal','.sqlite-wal','.sqlite-shm'))):p.unlink()
def retain_full_input(root,state):
 """Persist one explicitly requested full-run input outside routine cleanup."""
 retain_date=os.environ.get('CM20_RETAIN_FULL_INPUT_DATE')
 if retain_date!=state['date']:return None
 assert re.fullmatch(r'\d{4}-\d{2}-\d{2}',retain_date),'Invalid retained-input date'
 record=state.get('jobs',{}).get('full');assert record and record['races']==expected_full_races(state,record.get('races'))
 source=root/'full'/record['localFilename']
 assert source.name.endswith('.sqlite.gz') and source.is_file()
 assert digest(source)==record['sha256'],'Full input changed before retention'
 destination=STATE_ROOT/'retained-inputs'/retain_date;destination.mkdir(parents=True,exist_ok=True)
 target=destination/'input.sqlite.gz';partial=destination/'input.sqlite.gz.partial'
 if target.exists():assert digest(target)==record['sha256'],'Existing retained input differs'
 else:
  with source.open('rb') as incoming,partial.open('wb') as outgoing:shutil.copyfileobj(incoming,outgoing,1024*1024)
  assert digest(partial)==record['sha256'];partial.replace(target)
 for name in ('manifest.json','schedule-verification.json','selection.json','submission.json'):
  artifact=root/'full'/name
  if artifact.exists():shutil.copy2(artifact,destination/name)
 receipt={'date':retain_date,'races':record['races'],'sha256':record['sha256'],'bytes':target.stat().st_size,
          'path':str(target),'originalFilename':record['localFilename'],'retainedAt':dt.datetime.now(dt.UTC).isoformat()}
 write(destination/'retention.json',receipt)
 state['retainedFullInput']=receipt
 return receipt
def save(db,state):
 with db:
  with db.cursor() as c:c.execute('UPDATE cm_daily_runs SET state=%s,updated_at=now() WHERE campaign_id=%s AND study_date=%s',(Json(state),CAMPAIGN,state['date']))
def event(state,phase):
 state['phase']=phase
 print(json.dumps({'date':state['date'],'phase':phase}),flush=True)


def require_disk_space(folder,bytes_needed,stage):
 free=shutil.disk_usage(folder).free
 if free<bytes_needed:
  raise RuntimeError(f'{stage} needs {bytes_needed/1024**3:.2f} GiB free; {free/1024**3:.2f} GiB available; existing results retained')

def extract_result(compressed,result,races):
 # Budget for the unpacked database in addition to the compressed download.
 # Keep a reserve while streaming too, since compression ratios can vary.
 reserve=512*1024**2
 require_disk_space(result.parent,max(compressed.stat().st_size*2,races*800)+reserve,'Result decompression')
 partial=result.with_name(result.name+'.partial')
 with gzip.open(compressed,'rb') as source,partial.open('wb') as out:
  while chunk:=source.read(1024*1024):
   require_disk_space(result.parent,len(chunk)+reserve,'Result decompression')
   out.write(chunk)
 partial.replace(result)
def remote_name(state,stage):
 name=f"-umamoe-{CAMPAIGN}-{state['date'].replace('-','')}-{stage}-{state['nonce']}.sqlite.gz"
 assert '/' not in name and '..' not in name
 return name
def submit(db,state,stage,root):
 record=state.setdefault('jobs',{}).get(stage)
 if record is None:
  files=list(root.glob('-*.sqlite.gz'));assert len(files)==1
  p=files[0];record={'remoteFilename':remote_name(state,stage),'localFilename':p.name,'sha256':digest(p),'bytes':p.stat().st_size,'races':read(root/'manifest.json')['races']}
  state['jobs'][stage]=record;save(db,state) # persist identity BEFORE upload/rename
 name=record['remoteFilename']
 write(root/'submission.json',record)
 box=get_storagebox()
 if box.read_status(name) is None and not record.get('committed'):
  p=root/record['localFilename'];assert digest(p)==record['sha256']
  record['renameAttempted']=True;save(db,state)
  box.submit_file(p,name,record['sha256'])
 record['committed']=True;save(db,state)
 event(state,stage+'-submitted');save(db,state)
 return record
def collect(db,state,stage,root):
 record=state.get('jobs',{}).get(stage)
 if record:
  cached=local_result_status(root,record)
  if cached:return cached
 record=submit(db,state,stage,root)
 box=get_storagebox()
 started=time.monotonic();last=None;compressed=root/'result.sqlite.gz'
 while True:
  status=box.read_status(record['remoteFilename'])
  if status:
   assert status['name']==record['remoteFilename']
   if status.get('input_sha256'):assert status['input_sha256']==record['sha256']
   write(root/'remote-status.json',status)
   key=(status['state'],status.get('races_completed',0)//1_000_000)
   if key!=last:print(json.dumps({'stage':stage,'state':status['state'],'races':status.get('races_completed',0)}),flush=True);last=key
   if status['state']=='failed':raise TerminalFailure('Remote simulation failed; retained inputs and status for diagnosis')
   if status['state']=='done':
    assert status['input_sha256']==record['sha256'] and status['races_completed']==record['races']
    if not compressed.exists() or digest(compressed)!=status['result_sha256']:
     require_disk_space(root,record['races']*800+512*1024**2,'Result download')
     box.download_result(record['remoteFilename'],compressed,status['result_sha256'])
    break
  if time.monotonic()-started>48*3600:raise RuntimeError('Remote job exceeded 48h; state retained, retry resumes monitoring')
  time.sleep(30)
 try:
  box.fetch_worker_log(record['remoteFilename'],root/'worker.log')
 except Exception as error:
  print(json.dumps({'phase':'storagebox-worker-log-warning','error':f'{type(error).__name__}: {error}'}),flush=True)
 result=root/'result.sqlite'
 if not result.exists():
  extract_result(compressed,result,record['races'])
 verify(root,record)
 if state.get('publicationMode')!='preview':
  freed=retire_verified_transport(root,record,retain_input=(stage=='full' and os.environ.get('CM20_RETAIN_FULL_INPUT_DATE')==state['date']))
  print(json.dumps({'stage':stage,'verifiedTransportRetiredBytes':freed}),flush=True)
 return status
def verify(root,record):
 input_path=root/record['localFilename'].removesuffix('.gz')
 if not input_path.exists():
  # Retired input copies are redundant after exact returned-input verification.
  # Pin the retained result bytes so a restart cannot silently skip verification.
  retired=read(root/'input-cleanup.json');verified=read(root/'input-verification.json')
  assert retired['inputSha256']==record['sha256'] and retired['races']==record['races']
  assert verified['allInputRowsUnchanged'] and verified['races']==record['races']
  assert digest(root/'result.sqlite')==retired['resultSqliteSha256'],'Retained result changed after input cleanup'
  return
 with sqlite3.connect(f'file:{input_path}?mode=ro',uri=True) as a,sqlite3.connect(f'file:{root/"result.sqlite"}?mode=ro',uri=True) as b:
  assert b.execute('pragma integrity_check').fetchone()[0]=='ok'
  for table in ('teams','matchups'):
   cols=[r[1] for r in a.execute(f'pragma table_info({table})')]
   assert all(c in [r[1] for r in b.execute(f'pragma table_info({table})')] for c in cols)
   ca=a.execute(f'SELECT {",".join(cols)} FROM {table} ORDER BY id');cb=b.execute(f'SELECT {",".join(cols)} FROM {table} ORDER BY id')
   total=0;team_inputs=[]
   while rows:=ca.fetchmany(10000):
    assert rows==cb.fetchmany(10000),f'Returned {table} inputs differ';total+=len(rows)
    if table=='teams':team_inputs.extend(dict(zip(cols,row)) for row in rows)
   assert not cb.fetchone(),'Extra returned input rows'
   if table=='matchups':assert total==record['races']
   else:write(root/'team-inputs.private.json',{'teams':team_inputs})
 write(root/'input-verification.json',{'allInputRowsUnchanged':True,'races':record['races']})

def full_run_first_priors(prior,known_teams):
 """Restore history; retain campaign-final exclusions, review only cap pauses."""
 prior=json.loads(json.dumps(prior))
 owners={str(o['viewerId']):o for o in prior.get('owners',[])}
 excluded={(str(e['viewerId']),e['signature']):e for e in prior.get('excludedTeams',[])
           if final_exclusion_reason(e.get('reason'))}
 paused=[]
 for row in known_teams:
  viewer,signature,team,benched,reason=row[:5];last_reviewed=row[5] if len(row)>5 else None
  viewer=str(viewer)
  owner=owners.setdefault(viewer,{'viewerId':viewer,'selectedSignatures':[]})
  owner.setdefault('selectedSignatures',[])
  evidence={e['signature']:e for e in owner.get('publicationEvidence',[])}
  n=team['evaluationRaces'];assert n>0
  if prior.get('selectionSource')!='unpublished-reconciliation' or signature not in evidence:
   evidence[signature]={'signature':signature,'rate':team['teamWins']/n,'n':n,'teamId':team['teamId']}
  owner['publicationEvidence']=list(evidence.values())
  if benched and reason=='retained-team cap':
   paused.append({'viewerId':viewer,'signature':signature,'rate':team['teamWins']/n,'n':n,
    'lastReviewedAt':last_reviewed.isoformat() if hasattr(last_reviewed,'isoformat') else last_reviewed,
    'pausedAt':row[6].isoformat() if len(row)>6 and hasattr(row[6],'isoformat') else (row[6] if len(row)>6 else team.get('evaluationSnapshotId','')[-10:] or '0000-00-00')})
  elif benched and final_exclusion_reason(reason):
   previous=excluded.get((viewer,signature),{})
   excluded[(viewer,signature)]={**previous,'viewerId':viewer,'signature':signature,'reason':reason,
    'date':previous.get('date') or (row[6].isoformat() if len(row)>6 and hasattr(row[6],'isoformat') else (row[6] if len(row)>6 else prior.get('date')))}
  elif not benched and signature not in owner['selectedSignatures']:
   owner['selectedSignatures'].append(signature)
 paused_keys={(v['viewerId'],v['signature']) for v in paused}
 for viewer,owner in owners.items():
  owner['selectedSignatures']=[s for s in owner['selectedSignatures'] if (viewer,s) not in paused_keys and (viewer,s) not in excluded]
 prior.update(owners=list(owners.values()),excludedOwners=[],excludedTeams=list(excluded.values()),pausedTeams=paused)
 return prior

def freeze_cutoff(date,override=None):
 default=dt.datetime.fromisoformat(date+'T08:00:00+00:00')
 if CONFIG.get('cutoff_at_start') and not (CAMPAIGN=='cm22' and date>='2026-11-06'):
  value=dt.datetime.now(dt.UTC) if override is None else dt.datetime.fromisoformat(override.replace('Z','+00:00'))
  assert value.tzinfo is not None,'Explicit cutoff requires a timezone'
  value=value.astimezone(dt.UTC)
  assert default<=value<=dt.datetime.now(dt.UTC),'Cutoff must be between study start and now'
  return value.isoformat().replace('+00:00','Z')
 if override is None:return date+'T08:00:00Z'
 value=dt.datetime.fromisoformat(override.replace('Z','+00:00'))
 assert value.tzinfo is not None,'Explicit cutoff requires a timezone'
 value=value.astimezone(dt.UTC)
 assert value.date().isoformat()==date,'Cutoff must belong to the study date in UTC'
 assert default<=value<=dt.datetime.now(dt.UTC),'Cutoff must be between 08:00 UTC and now'
 return value.isoformat().replace('+00:00','Z')

def _delete_snapshot_for_overwrite(cursor,sid):
 cursor.execute('DELETE FROM cm_daily_priors WHERE snapshot_id=%s',(sid,))
 cursor.execute('DELETE FROM cm_snapshot_owners WHERE snapshot_id=%s',(sid,))
 cursor.execute('DELETE FROM simulation_aggregate_payloads WHERE snapshot_id=%s',(sid,))
 cursor.execute('DELETE FROM simulation_teams WHERE snapshot_id=%s',(sid,))
 cursor.execute('DELETE FROM simulation_builds WHERE snapshot_id=%s',(sid,))
 cursor.execute('DELETE FROM simulation_snapshots WHERE snapshot_id=%s',(sid,))

def _restore_known_teams_before_date(cursor,campaign,date):
 """Roll back known/benched/review history to the end of the latest earlier study date."""
 cursor.execute('DELETE FROM cm_team_reviews WHERE campaign_id=%s AND last_reviewed_at>=%s',(campaign,date))
 cursor.execute('DELETE FROM cm_benched_teams WHERE campaign_id=%s AND benched_at>=%s',(campaign,date))
 cursor.execute('DELETE FROM cm_known_teams WHERE campaign_id=%s AND first_evaluated_at>=%s',(campaign,date))
 cursor.execute('''SELECT viewer_id,signature FROM cm_known_teams
  WHERE campaign_id=%s AND (last_evaluated_at>=%s OR benched_at>=%s)
  ORDER BY viewer_id,signature''',(campaign,date,date))
 affected=cursor.fetchall()
 if not affected:
  sync_team_aliases(cursor,campaign)
  return 0
 cursor.execute('''SELECT study_date,snapshot_id,priors FROM cm_daily_priors
  WHERE campaign_id=%s AND study_date<%s ORDER BY study_date DESC''',(campaign,date))
 prior_days=cursor.fetchall()
 assert prior_days,f'Cannot restore pre-{date} known teams for {campaign}: no earlier cm_daily_priors found'
 prev_date,prev_sid,_=prior_days[0]
 cursor.execute('''SELECT state FROM cm_selection_state
  WHERE campaign_id=%s AND study_date=%s ORDER BY campaign_start DESC LIMIT 1''',(campaign,prev_date))
 sel_row=cursor.fetchone()
 excluded_evidence={}
 if sel_row and isinstance(sel_row[0],dict):
  for entry in sel_row[0].get('excludedTeams',[]):
   excluded_evidence[(str(entry['viewerId']),entry['signature'])]=entry
 latest_eval={}
 latest_bench={}
 for prior_date,_,priors in prior_days:
  for owner in priors.get('owners',[]):
   viewer=str(owner['viewerId'])
   for ev in owner.get('publicationEvidence',[]):
    key=(viewer,ev['signature'])
    if key not in latest_eval:latest_eval[key]=(prior_date,ev['teamId'])
   for ev in owner.get('benchedEvidence',[]):
    key=(viewer,ev['signature'])
    if key not in latest_bench:latest_bench[key]=(prior_date,ev)
 restored=0
 for viewer,signature in affected:
  key=(str(viewer),signature)
  assert key in latest_eval,f'Missing pre-{date} evaluation history for {campaign} {viewer}/{signature}'
  last_eval_date,prev_team_id=latest_eval[key]
  cursor.execute('''SELECT team_id,display_name,member_build_ids,member_card_ids,member_chara_ids,member_styles,
   search_document,evaluation_races,team_wins,member_wins,COALESCE(evaluation_snapshot_id,snapshot_id),
   is_benched,bench_reason,bench_date
   FROM simulation_teams WHERE snapshot_id=%s AND team_id=%s''',(prev_sid,prev_team_id))
  row=cursor.fetchone()
  assert row,f'Missing pre-{date} team {prev_team_id} in snapshot {prev_sid}'
  team={'teamId':row[0],'displayName':row[1],'memberBuildIds':row[2],'memberCardIds':row[3],
        'memberCharaIds':row[4],'memberStyles':row[5],'searchDocument':row[6],
        'evaluationRaces':row[7],'teamWins':row[8],'memberWins':row[9],'evaluationSnapshotId':row[10]}
  cursor.execute('''SELECT build_id,input,popularity_score,card_id,chara_id,running_style,display_name,public_data
   FROM simulation_builds WHERE snapshot_id=%s AND build_id=ANY(%s) ORDER BY build_id''',(prev_sid,row[2]))
  builds=[{'buildId':v[0],'input':v[1],'popularityScore':v[2],'cardId':v[3],'charaId':v[4],
           'runningStyle':v[5],'displayName':v[6],'publicData':v[7]} for v in cursor.fetchall()]
  assert {v['buildId'] for v in builds}==set(row[2]),f'Missing pre-{date} builds for {prev_team_id} in {prev_sid}'
  is_benched=bool(row[11])
  bench_reason=row[12] if is_benched else None
  bench_date=(row[13] or (latest_bench[key][0] if key in latest_bench else last_eval_date)) if is_benched else None
  evidence=None
  if is_benched:
   evidence=excluded_evidence.get(key) or (latest_bench[key][1] if key in latest_bench else None) or {
    'signature':signature,'teamId':prev_team_id,'reason':bench_reason,'date':bench_date.isoformat() if hasattr(bench_date,'isoformat') else str(bench_date)}
  cursor.execute('''UPDATE cm_known_teams SET last_evaluated_at=%s,is_benched=%s,benched_at=%s,reason=%s,
   evidence=%s,team_data=%s,builds_data=%s,updated_at=now()
   WHERE campaign_id=%s AND viewer_id=%s AND signature=%s''',
   (last_eval_date,is_benched,bench_date,bench_reason,Json(evidence) if evidence is not None else None,
    Json(team),Json(builds),campaign,viewer,signature))
  if is_benched:
   cursor.execute('''INSERT INTO cm_benched_teams(campaign_id,viewer_id,signature,benched_at,reason,evidence,team_data,builds_data)
    VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
    ON CONFLICT(campaign_id,viewer_id,signature) DO UPDATE SET benched_at=excluded.benched_at,reason=excluded.reason,
     evidence=excluded.evidence,team_data=excluded.team_data,builds_data=excluded.builds_data,updated_at=now()''',
    (campaign,viewer,signature,bench_date,bench_reason,Json(evidence),Json(team),Json(builds)))
  restored+=1
 sync_team_aliases(cursor,campaign)
 return restored

def reset_for_overwrite(db,date):
 """Reset a campaign's latest study date for a clean rerun while keeping any live snapshot up until publish."""
 root=safe_workspace(STATE_ROOT/'runs'/date)
 with db:
  with db.cursor() as c:
   c.execute('''SELECT max(study_date) FROM (
    SELECT study_date FROM cm_daily_runs WHERE campaign_id=%s
    UNION ALL SELECT study_date FROM cm_daily_priors WHERE campaign_id=%s
    UNION ALL SELECT study_date FROM cm_selection_state WHERE campaign_id=%s
   ) dates WHERE study_date>%s''',(CAMPAIGN,CAMPAIGN,CAMPAIGN,date))
   newer=c.fetchone()[0]
   assert newer is None,f'Refusing to overwrite {CAMPAIGN} {date}: newer study date {newer} exists'
   restored=_restore_known_teams_before_date(c,CAMPAIGN,date)
   c.execute('DELETE FROM cm_selection_state WHERE campaign_id=%s AND study_date=%s',(CAMPAIGN,date))
   c.execute('DELETE FROM cm_daily_runs WHERE campaign_id=%s AND study_date=%s',(CAMPAIGN,date))
   removed_run=c.rowcount
 removed_dir=False
 if root.exists():
  shutil.rmtree(root)
  removed_dir=True
 print(json.dumps({'date':date,'campaign':CAMPAIGN,'phase':'overwrite-reset','removedRunRow':bool(removed_run),'restoredKnownTeams':restored,'removedWorkspace':removed_dir}),flush=True)

def freeze(db,date,preview=False,cutoff_override=None,overwrite=False):
 cutoff=freeze_cutoff(date,cutoff_override);root=safe_workspace(STATE_ROOT/'runs'/date)
 root.mkdir(parents=True,exist_ok=True)
 source=root/'captures';source.mkdir(exist_ok=True)
 with db.cursor() as c:
  c.execute('SELECT 1 FROM cm_daily_runs WHERE campaign_id=%s AND study_date=%s',(CAMPAIGN,date));already_frozen=c.fetchone()
 if not already_frozen:
  ingest_summary = ingest_campaign(db, CAMPAIGN, cutoff)
  print(json.dumps({'phase':'lobby-ingest',**ingest_summary}),flush=True)
 with db:
  with db.cursor() as c:
   c.execute('SELECT state FROM cm_daily_runs WHERE campaign_id=%s AND study_date=%s',(CAMPAIGN,date));old=c.fetchone()
   if old:
    if cutoff_override is not None:assert old[0]['cutoff']==cutoff,'Existing freeze has another cutoff; explicitly retire it before refreezing'
    assert old[0].get('campaign',CAMPAIGN)==CAMPAIGN,'Frozen event differs'
    if preview:assert old[0].get('publicationMode')=='preview','Existing day is not a preview; refusing to change its publication policy'
    return old[0]
   campaign_start=os.environ.get(CAMPAIGN.upper()+'_CAMPAIGN_START',CONFIG['start'])
   campaign_day=(dt.date.fromisoformat(date)-dt.date.fromisoformat(campaign_start)).days+1
   assert campaign_day>=1,'Study date precedes the configured campaign start'
   hashes=[]
   seen_shas=set()
   owner_ids=set()
   if postgres_lobby_tables_available(db):
    for sha,payload in stream_postgres_captures(db,CAMPAIGN,cutoff):
     write(source/(sha+'.json'),payload);seen_shas.add(sha);hashes.append(sha);owner_ids.add(str(payload['owner']['viewer_id']))
   with db.cursor(name='cm_freeze_captures') as stream:
    stream.itersize=100
    stream.execute('SELECT capture_sha256,payload FROM cm_team_captures WHERE event_id=%s AND COALESCE(archived_at,ingested_at)<=%s AND captured_at<=%s ORDER BY capture_sha256',(CONFIG['event_id'],cutoff,cutoff))
    for sha,payload in stream:
     if sha in seen_shas:continue
     write(source/(sha+'.json'),payload);seen_shas.add(sha);hashes.append(sha);owner_ids.add(str(payload['owner']['viewer_id']))
   hashes.sort()
   assert len(hashes)>=3 and len(owner_ids)>=3,f'Insufficient {CAMPAIGN.upper()} captures'
   write(root/'capture-manifest.private.json',{'cutoff':cutoff,'captureSha256s':hashes})
   provenance=root/'provenance';provenance.mkdir(exist_ok=True)
   (provenance/'tools').mkdir(exist_ok=True)
   for name in ('build-cm20-screening.mjs','build-cm20-publication.mjs','build-cm20-local-preview.py','finalize-cm20-local-preview.mjs','finalize-simdata-skill-assets.mjs','simdata-skill-build-counts.mjs'):
    shutil.copy2(HERE/name,provenance/'tools'/name)
   for name in ('resources.py','resources.mjs','adaptive_sampling.py','competitive_reviews.py','engine_provenance.py','artifact_lifecycle.py','catalogue_retention.py','support_card_usage.py','team_ids.py'):
    shutil.copy2(PKG_ROOT/name,provenance/name)
   if usage_required(CAMPAIGN+'-'+date):
    for name in ('player_usage.py','player-usage.sql','all-team-usage.sql'):shutil.copy2(PKG_ROOT/name,provenance/name)
   shutil.copy2(PKG_ROOT/'aggregate_skills.py',provenance/'aggregate-snapshot-skills.py')
   shutil.copy2(PKG_ROOT/'skill_decoder'/'decode_bulk_skills.py',provenance/'decode_bulk_skills.py')
   frozen_res = fetch_and_freeze(cache_root=STATE_ROOT/'resources')
   res_sha = frozen_res['bundleSha256']
   res_dir = frozen_res['bundleDir']
   os.environ['CM_RESOURCES_DIR'] = res_dir
   os.environ['CM_RESOURCE_BUNDLE_SHA256'] = res_sha
   pol_hash = policy_hash(res_sha)
   yesterday=(dt.date.fromisoformat(date)-dt.timedelta(days=1)).isoformat()
   c.execute('SELECT state FROM cm_selection_state WHERE campaign_id=%s AND campaign_start=%s AND study_date=%s AND policy_hash=%s',(CAMPAIGN,campaign_start,yesterday,pol_hash));prior=c.fetchone()
   if not prior:
    c.execute('SELECT priors FROM cm_daily_priors WHERE campaign_id=%s AND study_date=%s',(CAMPAIGN,yesterday));prior=c.fetchone()
   prior=prior[0] if prior else {'owners':[]}
   if prior.get('policyHash')!=pol_hash:prior={'owners':[],'engineIdentity':prior.get('engineIdentity'),'engineBinary':prior.get('engineBinary')}
   sync_final_benches(c,CAMPAIGN,prior)
   c.execute('''SELECT k.viewer_id,k.signature,k.team_data,k.is_benched,k.reason,r.last_reviewed_at,k.benched_at
    FROM cm_known_teams k LEFT JOIN cm_team_reviews r USING(campaign_id,viewer_id,signature)
    WHERE k.campaign_id=%s ORDER BY k.viewer_id,k.signature''',(CAMPAIGN,))
   prior=full_run_first_priors(prior,c.fetchall())
   write(root/'priors.json',prior)
   ensure_campaign_team_id_key_cursor(c,CAMPAIGN)
   gen_hashes = {p.relative_to(provenance).as_posix():digest(p) for p in sorted(provenance.rglob('*')) if p.is_file()}
   state={'date':date,'campaign':CAMPAIGN,'eventConfig':CONFIG,'phase':'frozen','publicationMode':'preview' if preview else 'live','selectionPolicy':'full-run-first-v1','pausedReviewPolicy':'competitive-v1','teamIdScheme':TEAM_ID_SCHEME_HMAC_V2,'campaignStart':campaign_start,'campaignDay':campaign_day,'fullBudget':configured_full_budget(),'nonce':secrets.token_hex(5),'captures':len(hashes),'cutoff':cutoff,'policyHash':pol_hash,'jobs':{},'priorEngine':prior.get('engineIdentity'),'priorEngineBinary':prior.get('engineBinary'),'resourceVersion':frozen_res['version'],'resourceSha256':res_sha,'resourceDir':res_dir,'generatorSha256s':gen_hashes,**({'overwriteExisting':True} if overwrite else {})}
   c.execute('INSERT INTO cm_daily_runs(campaign_id,study_date,state) VALUES(%s,%s,%s)',(CAMPAIGN,date,Json(state)))
 print(json.dumps({'date':date,'frozenCaptures':len(hashes)}),flush=True)
 return state

def generate_screen(root,state,force=False):
 folder=root/('screen-reset' if force else 'screen');folder.mkdir(exist_ok=True)
 if not (folder/'manifest.json').exists():
  cleanup_generated(folder)
  full_first=state.get('selectionPolicy')=='full-run-first-v1'
  competitive=state.get('pausedReviewPolicy')=='competitive-v1'
  run('build-cm20-screening.mjs',[root/'captures',folder],CM20_JOB_BASENAME=remote_name(state,'screen-reset' if force else 'screen').removesuffix('.sqlite.gz'),CM20_PRIORS=root/'priors.json',CM20_FORCE_SCREEN=int(force),CM20_FULL_RUN_FIRST=int(full_first),CM20_PAUSED_REVIEWS=int(full_first),CM20_COMPETITIVE_REVIEWS=int(competitive),CM20_REVIEW_BUDGET=500_000 if competitive else 1_000_000,CM20_SCREEN_BUDGET=(2_500_000 if competitive else 3_000_000) if full_first else int(os.environ.get('CM20_SCREEN_BUDGET','1000000')))
 return folder

def probe_engine(db,root,state):
 if not state.get('probeEngine'):
  folder=root/'probe';source=root/'probe-captures';source.mkdir(exist_ok=True)
  if not (folder/'manifest.json').exists():
   seen=set()
   for capture in sorted((root/'captures').glob('*.json')):
    data=read(capture);owner=str(data['owner']['viewer_id'])
    if owner in seen:continue
    seen.add(owner);write(source/capture.name,data)
    if len(seen)==3:break
   assert len(seen)==3
   cleanup_generated(folder)
   run('build-cm20-screening.mjs',[source,folder],CM20_SCREEN_BUDGET=3,CM20_PRIORS='',CM20_FORCE_SCREEN=1,CM20_JOB_BASENAME=remote_name(state,'probe').removesuffix('.sqlite.gz'))
  status=collect(db,state,'probe',folder)
  state['probeEngine']=identity(status);save(db,state)
 # A first-ever event still gets a cheap remote course/format smoke test.
 # Resource updates do not require discarding prior selection evidence.
 if state.get('priorEngineBinary'):
  return state['priorEngineBinary']!=read(root/'probe'/'remote-status.json')['binary']
 # Legacy priors have no separate binary field: conservatively reset once.
 return bool(state.get('priorEngine') and state['probeEngine']!=state['priorEngine'])

def horse(r,card,distance_index=3,surface_index=0):
 assert 0<=distance_index<4 and 0<=surface_index<2
 styles={'Nige':'nige','Senko':'senkou','Sashi':'sashi','Oikomi':'oikomi','Oonige':'oonige'}
 style=r['running_style'];native=['Nige','Senko','Sashi','Oikomi','Oonige'].index(style)
 grade=lambda v:'gfedcbas'[v-1]
 unique=next((s['level'] for s in r['skills'] if s['skill_id']<200000 or 900000<=s['skill_id']<1000000),1)
 return {'horseIndex':0,'frameOrder':0,'gateNumber':1,'popularity':1,'teamId':1,'teamMemberId':r['team_member_id'],
  'singleModeTeamRank':r['single_mode_team_rank'],'singleModeWinCount':r['single_mode_win_count'],'fanCount':r['fan_count'],
  'identity':{'charaId':card//100,'cardId':card,'viewerId':1 if r['has_viewer_id'] else 0,'mobId':0,'isUser':True},
  'runningStyle':styles[style],'rawStats':r['stats'],'motivation':r['motivation'],'distanceAptitude':grade(r['aptitudes']['distance'][distance_index]),
  'surfaceAptitude':grade(r['aptitudes']['ground'][surface_index]),'strategyAptitude':grade(r['aptitudes']['running_style'][0 if native==4 else native]),
  'uniqueSkillLevel':unique,'skills':[{'skillId':s['skill_id'],'level':s['level']} for s in r['skills']]}

def campaign_horse(r,card):
 return horse(r,card,CONFIG['distance_index'],CONFIG.get('surface_index',0))

def archive(output,state):
 sid=read(output/'manifest.json')['snapshots'][0]['snapshotId']
 return publish_snapshot_assets(output, sid)

def _catalog_rows(folder):
 """Yield private catalogue rows without materializing its runner metadata."""
 path=folder/'team-catalog.private.sqlite'
 if path.exists():
  with contextlib.closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True)) as sql:
   players={int(i):str(v) for i,v in sql.execute('SELECT owner_index,viewer_id FROM players')}
   rows=list(sql.execute('SELECT id,owner_index,signature FROM teams ORDER BY id'))
   assert len(players)==len(set(players.values())),'Viewer IDs must map one-to-one to owner indexes'
   assert all(int(owner) in players for _,owner,_ in rows),'Catalogue team has no owning viewer'
   assert len(rows)==len({(int(owner),str(signature)) for _,owner,signature in rows}),'Duplicate owner/signature mapping'
  return players,rows
 value=read(folder/'team-catalog.private.json')
 return ({int(v['ownerIndex']):str(v['viewerId']) for v in value['players']},
  [(int(v['id']),int(v['ownerIndex']),v['signature']) for v in value['teams']])

def _snapshot_aggregates(sid,folder,snapshot):
 summary=read(folder/'summary.json')
 if usage_required(sid):
  snapshot['playerUsage']={'schemaVersion':1}
  summary['playerUsage']={'schemaVersion':1}
 rows=[(sid,'summary',Json(summary)),(sid,'coverage',Json(read(folder/'coverage.json')))]
 rows.extend((sid,'character:'+read(path)['pair'],Json(read(path))) for path in sorted((folder/'characters').glob('*.json')))
 if snapshot.get('skillAnalysis'):
  skill_root=folder/'skills';overview=json.loads(gzip.decompress((skill_root/'overview.json.gz').read_bytes()))
  rows.append((sid,'skill-overview',Json(overview)));details=0
  for path in sorted((skill_root/'details').glob('*.json.gz'),key=lambda p:int(p.name.split('.')[0])):
   skill_id=int(path.name.split('.')[0]);payload=json.loads(gzip.decompress(path.read_bytes()))
   assert payload['skillId']==skill_id and payload['snapshotId']==sid
   rows.append((sid,f'skill-detail:{skill_id}',Json(payload)));details+=1
  assert details==len(overview['allPlayerCounts']) and details>0
 if snapshot.get('supportCardUsage'):
  payload=read(folder/'support-cards.json');assert payload['snapshotId']==sid
  rows.append((sid,'support-cards',Json(payload)))
 return rows

def sync_final_benches(cursor,campaign,priors):
 """Sync inactive rows: cap pauses are reversible; gap retirements are final."""
 assert re.fullmatch(r'cm\d+',campaign)
 rows=[]
 for e in priors.get('excludedTeams',[]):
  if e.get('reason')!='retained-team cap' and not final_exclusion_reason(e.get('reason'),campaign):continue
  date=e.get('date') or priors.get('date')
  assert date and dt.date.fromisoformat(date),'Final bench requires a decision date'
  rows.append((str(e['viewerId']),e['signature'],date,e['reason'],Json(e)))
 if not rows:return {'known':0,'snapshotRows':0}
 cursor.execute('CREATE TEMP TABLE cm_final_exclusions(viewer_id text,signature text,bench_date date,reason text,evidence jsonb) ON COMMIT DROP')
 execute_values(cursor,'INSERT INTO cm_final_exclusions VALUES %s',rows,page_size=500)
 eligibility_changed='(NOT k.is_benched OR k.reason IS DISTINCT FROM e.reason)' if _campaign_num(campaign)>=21 else 'NOT k.is_benched'
 cursor.execute(f'''UPDATE cm_known_teams k SET is_benched=true,benched_at=e.bench_date,
  reason=e.reason,evidence=e.evidence,updated_at=now() FROM cm_final_exclusions e
  WHERE k.campaign_id=%s AND k.viewer_id=e.viewer_id AND k.signature=e.signature AND {eligibility_changed}''',(campaign,))
 changed=cursor.rowcount
 conflict=('DO UPDATE SET benched_at=excluded.benched_at,reason=excluded.reason,evidence=excluded.evidence,team_data=excluded.team_data,builds_data=excluded.builds_data,updated_at=now()'
           if _campaign_num(campaign)>=21 else 'DO NOTHING')
 cursor.execute(f'''INSERT INTO cm_benched_teams(campaign_id,viewer_id,signature,benched_at,reason,evidence,team_data,builds_data)
  SELECT k.campaign_id,k.viewer_id,k.signature,k.benched_at,k.reason,k.evidence,k.team_data,k.builds_data
  FROM cm_known_teams k JOIN cm_final_exclusions e ON e.viewer_id=k.viewer_id AND e.signature=k.signature
  WHERE k.campaign_id=%s AND k.is_benched ON CONFLICT(campaign_id,viewer_id,signature) {conflict}''',(campaign,))
 cursor.execute('''UPDATE simulation_teams t SET is_benched=true,bench_reason=k.reason,bench_date=k.benched_at,
  evaluation_snapshot_id=COALESCE(t.evaluation_snapshot_id,k.team_data->>'evaluationSnapshotId')
  FROM cm_known_teams k WHERE k.campaign_id=%s AND k.is_benched
   AND t.team_id=k.team_data->>'teamId'
   AND t.snapshot_id ~ ('^' || k.campaign_id || '-[0-9]{4}-[0-9]{2}-[0-9]{2}$')
   AND t.snapshot_id >= k.campaign_id || '-' || k.benched_at::text
   AND (NOT t.is_benched OR t.bench_reason IS DISTINCT FROM k.reason OR t.bench_date IS DISTINCT FROM k.benched_at)''',(campaign,))
 return {'known':changed,'snapshotRows':cursor.rowcount}

def register_benched_teams(cursor,sid,priors):
 """Persist newly benched teams and mark their evaluated snapshot rows."""
 campaign=sid.split('-',1)[0];assert re.fullmatch(r'cm\d+',campaign)
 stored=0
 for owner in priors['owners']:
  viewer=str(owner['viewerId'])
  for evidence in owner.get('benchedEvidence',[]):
   cursor.execute('''SELECT team_id,display_name,member_build_ids,member_card_ids,member_chara_ids,member_styles,
    search_document,evaluation_races,team_wins,member_wins FROM simulation_teams
    WHERE snapshot_id=%s AND team_id=%s AND NOT is_benched''',(sid,evidence['teamId']))
   row=cursor.fetchone();assert row,'New bench source team is missing'
   team={'teamId':row[0],'displayName':row[1],'memberBuildIds':row[2],'memberCardIds':row[3],
         'memberCharaIds':row[4],'memberStyles':row[5],'searchDocument':row[6],
         'evaluationRaces':row[7],'teamWins':row[8],'memberWins':row[9],'evaluationSnapshotId':sid}
   cursor.execute('''SELECT build_id,input,popularity_score,card_id,chara_id,running_style,display_name,public_data
    FROM simulation_builds WHERE snapshot_id=%s AND build_id=ANY(%s) ORDER BY build_id''',(sid,row[2]))
   builds=[{'buildId':v[0],'input':v[1],'popularityScore':v[2],'cardId':v[3],'charaId':v[4],
            'runningStyle':v[5],'displayName':v[6],'publicData':v[7]} for v in cursor.fetchall()]
   assert {v['buildId'] for v in builds}==set(row[2])
   cursor.execute('''INSERT INTO cm_benched_teams(campaign_id,viewer_id,signature,benched_at,reason,evidence,team_data,builds_data)
    VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
    ON CONFLICT(campaign_id,viewer_id,signature) DO UPDATE SET reason=excluded.reason,evidence=excluded.evidence,
     team_data=excluded.team_data,builds_data=excluded.builds_data,updated_at=now()''',
    (campaign,viewer,evidence['signature'],priors['date'],evidence['reason'],Json(evidence),Json(team),Json(builds)))
   cursor.execute('''UPDATE cm_known_teams SET is_benched=true,benched_at=%s,reason=%s,evidence=%s,
    team_data=%s,builds_data=%s,updated_at=now()
    WHERE campaign_id=%s AND viewer_id=%s AND signature=%s''',
    (priors['date'],evidence['reason'],Json(evidence),Json(team),Json(builds),campaign,viewer,evidence['signature']))
   assert cursor.rowcount==1,'New bench source team was not stored as a known team'
   cursor.execute('''UPDATE simulation_teams SET is_benched=true,bench_reason=%s,evaluation_snapshot_id=%s,bench_date=%s
    WHERE snapshot_id=%s AND team_id=%s AND NOT is_benched''',(evidence['reason'],sid,priors['date'],sid,evidence['teamId']))
   assert cursor.rowcount==1,'New bench source team was not marked benched'
   stored+=1
 return stored

def persist_evaluated_teams(cursor,sid,priors):
 """Keep the latest full-run result for every signature, not only final benches."""
 campaign=sid.split('-',1)[0];assert re.fullmatch(r'cm\d+',campaign)
 rows=[(str(owner['viewerId']),evidence['signature'],evidence['teamId']) for owner in priors['owners'] for evidence in owner.get('publicationEvidence',[])]
 if not rows:return 0
 cursor.execute('CREATE TEMP TABLE cm_evaluated_now(viewer_id text,signature text,team_id text PRIMARY KEY) ON COMMIT DROP')
 execute_values(cursor,'INSERT INTO cm_evaluated_now VALUES %s',rows,page_size=1000)
 cursor.execute('''INSERT INTO cm_known_teams(campaign_id,viewer_id,signature,first_evaluated_at,last_evaluated_at,team_data,builds_data)
  SELECT %s,e.viewer_id,e.signature,%s,%s,
   jsonb_build_object('teamId',t.team_id,'displayName',t.display_name,'memberBuildIds',t.member_build_ids,
    'memberCardIds',t.member_card_ids,'memberCharaIds',t.member_chara_ids,'memberStyles',t.member_styles,
    'searchDocument',t.search_document,'evaluationRaces',t.evaluation_races,'teamWins',t.team_wins,
    'memberWins',t.member_wins,'evaluationSnapshotId',t.snapshot_id),
   (SELECT jsonb_agg(jsonb_build_object('buildId',b.build_id,'input',b.input,'popularityScore',b.popularity_score,
     'cardId',b.card_id,'charaId',b.chara_id,'runningStyle',b.running_style,'displayName',b.display_name,
     'publicData',b.public_data) ORDER BY b.build_id)
    FROM simulation_builds b WHERE b.snapshot_id=t.snapshot_id AND b.build_id=ANY(t.member_build_ids))
  FROM cm_evaluated_now e JOIN simulation_teams t ON t.snapshot_id=%s AND t.team_id=e.team_id AND NOT t.is_historical
  ON CONFLICT(campaign_id,viewer_id,signature) DO UPDATE SET last_evaluated_at=excluded.last_evaluated_at,
   is_benched=false,benched_at=NULL,reason=NULL,evidence=NULL,
   team_data=excluded.team_data,builds_data=excluded.builds_data,updated_at=now()
   WHERE NOT cm_known_teams.is_benched OR cm_known_teams.reason='retained-team cap' ''',(campaign,priors['date'],priors['date'],sid))
 assert cursor.rowcount==len(rows),'Not every evaluated team was stored in known-team history'
 stored=cursor.rowcount
 # A promoted pause must not be re-paused by a later legacy schema backfill.
 cursor.execute('''DELETE FROM cm_benched_teams b USING cm_evaluated_now e
  WHERE b.campaign_id=%s AND b.viewer_id=e.viewer_id AND b.signature=e.signature
   AND b.reason='retained-team cap' ''',(campaign,))
 return stored

def record_paused_reviews(db,root,state):
 """Persist service order only after verified prescreen outcomes are available."""
 path=root/'full'/'review-decisions.json'
 if not path.exists():return
 decision=read(path);players,catalogue=_catalog_rows(root/state['screenFolder'])
 owner_by_signature={(owner,signature) for _,owner,signature in catalogue}
 with db:
  with db.cursor() as c:
   for review in decision['reviews']:
    owner=review['ownerIndex'];assert (owner,review['signature']) in owner_by_signature
    assert (owner,review['referenceSignature']) in owner_by_signature
    c.execute('''INSERT INTO cm_team_reviews(campaign_id,viewer_id,signature,last_reviewed_at,decision)
     VALUES(%s,%s,%s,%s,%s) ON CONFLICT(campaign_id,viewer_id,signature) DO UPDATE SET
      last_reviewed_at=excluded.last_reviewed_at,decision=excluded.decision,
      review_count=cm_team_reviews.review_count+1
     WHERE cm_team_reviews.last_reviewed_at<excluded.last_reviewed_at''',
     (CAMPAIGN,players[owner],review['signature'],state['date'],Json(review)))

def mark_new_teams(cursor,sid,priors):
 """Mark evaluated teams whose signature was absent from the latest earlier campaign catalogue."""
 campaign=sid.split('-',1)[0];assert re.fullmatch(r'cm\d+',campaign)
 cursor.execute('''SELECT priors FROM cm_daily_priors
  WHERE campaign_id=%s AND study_date<%s AND snapshot_id LIKE %s ORDER BY study_date DESC LIMIT 1''',(campaign,priors['date'],campaign+'-%'))
 row=cursor.fetchone();previous=row[0] if row else {'owners':[]}
 previous_by_viewer={str(owner['viewerId']):set(owner.get('catalogueSignatures',[])) for owner in previous.get('owners',[])}
 cursor.execute('SELECT viewer_id,signature FROM cm_known_teams WHERE campaign_id=%s AND first_evaluated_at<%s',(campaign,priors['date']))
 for viewer,signature in cursor.fetchall():previous_by_viewer.setdefault(str(viewer),set()).add(signature)
 new_ids=[]
 for owner in priors['owners']:
  known=previous_by_viewer.get(str(owner['viewerId']),set())
  new_ids.extend(evidence['teamId'] for evidence in owner.get('publicationEvidence',[]) if evidence['signature'] not in known)
 new_ids=sorted(set(new_ids))
 if not new_ids:return 0
 cursor.execute('''UPDATE simulation_teams SET is_new_today=true
  WHERE snapshot_id=%s AND team_id=ANY(%s) AND NOT is_new_today''',(sid,new_ids))
 assert cursor.rowcount==len(new_ids),'New-team snapshot rows were not marked exactly once'
 return len(new_ids)

def _load_optional_skills_map():
 if not (os.environ.get('CM_RESOURCES_DIR') or os.environ.get('SIMDATA_RESOURCES_DIR')):return None
 return load_skills()

def copy_historical_builds(cursor,sid,campaign,candidates_from,candidates_where,skills_map=None):
 """Avoid sorting/deduplicating every historical JSON payload in PostgreSQL temp files."""
 if skills_map is None:skills_map=_load_optional_skills_map()
 seen=set();total=0
 with cursor.connection.cursor(name='cm_history_builds_'+secrets.token_hex(4)) as stream:
  stream.itersize=100
  stream.execute('SELECT k.builds_data '+candidates_from+' '+candidates_where,(campaign,))
  while batch:=stream.fetchmany(100):
   rows=[]
   for (builds,) in batch:
    for build in builds:
     bid=build['buildId']
     if bid in seen:continue
     seen.add(bid)
     public_data=dict(build['publicData'])
     inp=build.get('input') or {}
     if public_data.get('fans') is None and type(inp.get('fanCount')) is int and inp['fanCount']>=0:public_data['fans']=inp['fanCount']
     if public_data.get('wins') is None and type(inp.get('singleModeWinCount')) is int and inp['singleModeWinCount']>=0:public_data['wins']=inp['singleModeWinCount']
     if skills_map is not None:
      sp=recompute_public_data_skill_points(public_data,skills_map)
      if sp is not None:public_data['skillPoints']=sp
     rows.append((sid,bid,Json(build['input']),build['popularityScore'],build['cardId'],build['charaId'],
      build['runningStyle'],build['displayName'],Json(public_data)))
   if rows:
    execute_values(cursor,'''INSERT INTO simulation_builds(snapshot_id,build_id,input,popularity_score,card_id,chara_id,running_style,display_name,public_data)
     VALUES %s ON CONFLICT DO NOTHING''',rows,page_size=100)
    total+=len(rows)
 return total

def materialize_known_teams(cursor,sid,players,current_signatures):
 """Materialize every earlier evaluated variant, including excluded players."""
 campaign=sid.split('-',1)[0];assert re.fullmatch(r'cm\d+',campaign)
 owner_by_viewer={str(viewer):f'p{owner}' for owner,viewer in players.items()}
 # Preserve today's player numbering; append anonymous owners who no longer
 # participate so their previously evaluated teams remain searchable.
 cursor.execute('''SELECT k.viewer_id,min(t.owner_key)
  FROM cm_known_teams k LEFT JOIN simulation_teams t
   ON t.snapshot_id=%s AND t.team_id=k.team_data->>'teamId'
  WHERE k.campaign_id=%s GROUP BY k.viewer_id ORDER BY k.viewer_id''',(sid,campaign))
 known_owners=cursor.fetchall()
 used_indices=[int(key[1:]) for _,key in known_owners if key and re.fullmatch(r'p\d+',key)]
 next_owner=max([*players,*used_indices],default=-1)+1
 for viewer,existing_key in known_owners:
  viewer=str(viewer)
  if viewer not in owner_by_viewer:
   owner_by_viewer[viewer]=existing_key or f'p{next_owner}'
   if not existing_key:next_owner+=1
 if not owner_by_viewer:return 0
 cursor.execute('CREATE TEMP TABLE cm_current_players(viewer_id text PRIMARY KEY,owner_key text NOT NULL) ON COMMIT DROP')
 execute_values(cursor,'INSERT INTO cm_current_players VALUES %s',list(owner_by_viewer.items()),page_size=1000)
 cursor.execute('CREATE TEMP TABLE cm_current_signatures(viewer_id text,signature text,PRIMARY KEY(viewer_id,signature)) ON COMMIT DROP')
 signature_rows=[(viewer,signature) for viewer,signatures in current_signatures.items() for signature in signatures]
 if signature_rows:execute_values(cursor,'INSERT INTO cm_current_signatures VALUES %s',signature_rows,page_size=1000)
 candidates_from='FROM cm_known_teams k JOIN cm_current_players p USING(viewer_id)'
 candidates_where='''WHERE k.campaign_id=%s AND NOT EXISTS(
   SELECT 1 FROM cm_current_signatures c WHERE c.viewer_id=k.viewer_id AND c.signature=k.signature)'''
 copy_historical_builds(cursor,sid,campaign,candidates_from,candidates_where)
 cursor.execute('''INSERT INTO simulation_teams(snapshot_id,team_id,owner_key,display_name,member_build_ids,member_card_ids,member_chara_ids,member_styles,search_document,evaluation_races,team_wins,member_wins,is_benched,bench_reason,evaluation_snapshot_id,is_historical,bench_date)
  SELECT %s,k.team_data->>'teamId',p.owner_key,k.team_data->>'displayName',
   ARRAY(SELECT jsonb_array_elements_text(k.team_data->'memberBuildIds')),
   ARRAY(SELECT value::int FROM jsonb_array_elements_text(k.team_data->'memberCardIds')),
   ARRAY(SELECT value::int FROM jsonb_array_elements_text(k.team_data->'memberCharaIds')),
   ARRAY(SELECT value::int FROM jsonb_array_elements_text(k.team_data->'memberStyles')),
   k.team_data->>'searchDocument',(k.team_data->>'evaluationRaces')::int,(k.team_data->>'teamWins')::int,
   ARRAY(SELECT value::int FROM jsonb_array_elements_text(k.team_data->'memberWins')),
   k.is_benched,CASE WHEN k.is_benched THEN k.reason END,k.team_data->>'evaluationSnapshotId',true,k.benched_at
  '''+candidates_from+' '+candidates_where+''' ON CONFLICT DO NOTHING''',(sid,campaign))
 return cursor.rowcount

def persist_snapshot_owners(cursor,sid,players,campaign):
 """Record private viewer_id -> anonymous owner_key mappings for this snapshot."""
 rows=[(sid,str(viewer),f'p{owner}') for owner,viewer in players.items() if str(viewer).strip()]
 if rows:
  execute_values(
   cursor,
   'INSERT INTO cm_snapshot_owners(snapshot_id,viewer_id,owner_key) VALUES %s ON CONFLICT DO NOTHING',
   rows,
   page_size=1000,
  )
 # Keep cm_known_teams on the outer side of a materialized LEFT JOIN so Postgres
 # cannot flip an unanalyzed, freshly inserted snapshot_id to the outer side of
 # an O(N*M) nested loop over cm_known_teams.
 cursor.execute(
  '''WITH matched AS MATERIALIZED (
        SELECT k.viewer_id, t.owner_key
        FROM cm_known_teams k
        LEFT JOIN simulation_teams t
          ON t.snapshot_id = %s
         AND t.team_id = k.team_data->>'teamId'
        WHERE k.campaign_id = %s
          AND (k.team_data->>'teamId') IS NOT NULL
     )
     INSERT INTO cm_snapshot_owners(snapshot_id,viewer_id,owner_key)
     SELECT DISTINCT %s, viewer_id, owner_key
     FROM matched
     WHERE owner_key IS NOT NULL
       AND NULLIF(viewer_id, '') IS NOT NULL
     ON CONFLICT DO NOTHING''',
  (sid,campaign,sid),
 )

def _publish_streaming(db,root,output,state,status,dry_run):
 """Publish one team shard at a time; memory is independent of build JSON size."""
 snapshot=read(output/'manifest.json')['snapshots'][0];sid=snapshot['snapshotId'];folder=output/'data'/sid
 report=read(output/'validation.json');expected_races=expected_full_races(state,report.get('races'))
 assert report['races']==expected_races and report['wins']==expected_races and report['runnerExposures']==expected_races*9
 if not dry_run:assert read(output/'archive.json')['snapshotId']==sid
 card_names=read(folder/'summary.json')['cards'];private_path=output/'snapshot-inputs.private.sqlite'
 full_players,full_catalog=_catalog_rows(root/'full');screen_players,screen_catalog=_catalog_rows(root/state['screenFolder'])
 owned={}
 for _,owner,signature in screen_catalog:owned.setdefault(owner,[]).append(signature)
 metrics={};build_ids=set();build_count=team_count=exposures=wins=0
 aggregates=_snapshot_aggregates(sid,folder,snapshot)
 with contextlib.closing(sqlite3.connect(f'file:{private_path}?mode=ro',uri=True)) as inputs:
  with db:
   with db.cursor() as c:
    c.execute("SET LOCAL statement_timeout = '5min'")
    c.execute('SELECT enabled,source_manifest_sha256,public_metadata FROM simulation_snapshots WHERE snapshot_id=%s',(sid,));existing=c.fetchone()
    if existing and state.get('overwriteExisting'):
     _delete_snapshot_for_overwrite(c,sid)
     existing=None
    if existing:assert existing[1]==snapshot['sourceSha256'] and existing[2]==snapshot,'Existing snapshot differs; refusing to overwrite'
    if not existing:
     base=snapshot_base(CAMPAIGN)
     c.execute('INSERT INTO simulation_snapshots(snapshot_id,description,base_input,source_manifest_sha256,public_metadata,enabled) VALUES(%s,%s,%s,%s,%s,false)',(sid,snapshot['label'],Json(base),snapshot['sourceSha256'],Json(snapshot)))
    for path in sorted((folder/'teams').glob('*.gz')):
     shard=json.loads(gzip.decompress(path.read_bytes()))['teams'];build_rows=[];team_rows=[]
     for tid,t in shard.items():
      inp=inputs.execute('SELECT runners_json,cards_json FROM lobby_inputs WHERE team_id=?',(tid,)).fetchone();assert inp
      runners=json.loads(inp[0]);cards=json.loads(inp[1]);ids=[];names=[]
      for b,r,card in zip(t['members'],runners,cards,strict=True):
       h=campaign_horse(r,card);bid=hashlib.sha256(json.dumps([card,b['style'],h],sort_keys=True,separators=(',',':')).encode()).hexdigest();ids.append(bid)
       summary_card=card_names[str(card)];names.append(summary_card['name']+' · '+summary_card['outfit'])
       if bid not in build_ids:
        build_ids.add(bid);build_count+=1
        build_rows.append((sid,bid,Json(h),b['score'],card,card//100,b['racingStyle'],names[-1],Json({k:v for k,v in b.items() if k!='id'})))
      assert t['n']>0 and sum(t['memberWins'])==t['wins']<=t['n']
      team_rows.append((sid,tid,t['owner']['id'],' / '.join(names),ids,[b['card'] for b in t['members']],[b['chara'] for b in t['members']],[b['style'] for b in t['members']],' '.join(names+[str(b['card']) for b in t['members']]).lower(),t['n'],t['wins'],t['memberWins']))
      metrics[tid]=(t['wins'],t['n'],t['ci']);team_count+=1;exposures+=t['n'];wins+=t['wins']
     if not existing:
      if build_rows:execute_values(c,'INSERT INTO simulation_builds(snapshot_id,build_id,input,popularity_score,card_id,chara_id,running_style,display_name,public_data) VALUES %s ON CONFLICT DO NOTHING',build_rows,page_size=250)
      if team_rows:execute_values(c,'INSERT INTO simulation_teams(snapshot_id,team_id,owner_key,display_name,member_build_ids,member_card_ids,member_chara_ids,member_styles,search_document,evaluation_races,team_wins,member_wins) VALUES %s',team_rows,page_size=150)
    assert team_count==report['teams'] and exposures==expected_races*3 and wins==expected_races
    if not existing:
     execute_values(c,'INSERT INTO simulation_aggregate_payloads(snapshot_id,aggregate_key,payload) VALUES %s',aggregates,page_size=20)
    hmac_key=ensure_campaign_team_id_key_cursor(c,CAMPAIGN) if state.get('teamIdScheme')==TEAM_ID_SCHEME_HMAC_V2 else None
    evidence={}
    for team_id,owner,signature in full_catalog:
     public_id=_public_team_id(state,sid,team_id,full_players[owner],signature,hmac_key);win,n,ci=metrics[public_id]
     evidence.setdefault(owner,[]).append({'teamId':public_id,'signature':signature,'rate':win/n,'n':n,'ci':ci})
    selected={};benched={}
    for owner,values in evidence.items():
     selected[owner],benched[owner]=publication_selection(values,MAX_RETAINED_TEAMS_PER_OWNER if state.get('selectionPolicy')=='full-run-first-v1' else LEGACY_MAX_RETAINED_TEAMS_PER_OWNER)
     assert selected[owner]
    priors={'date':state['date'],'policyHash':state['policyHash'],'engineIdentity':identity(status),'engineBinary':status['binary'],'engineResources':status['resources'],'owners':[{'viewerId':screen_players[owner],'catalogueSignatures':sorted(signatures),'selectedSignatures':sorted(selected[owner]),'publicationEvidence':evidence[owner],'benchedEvidence':benched[owner]} for owner,signatures in owned.items()]}
    c.execute('SELECT count(*),sum(evaluation_races),sum(team_wins) FROM simulation_teams WHERE snapshot_id=%s AND NOT is_benched AND NOT is_historical',(sid,));assert c.fetchone()==(team_count,expected_races*3,expected_races)
    current_signatures={str(owner['viewerId']):{v['signature'] for v in owner.get('publicationEvidence',[])} for owner in priors['owners']}
    evaluated_stored=persist_evaluated_teams(c,sid,priors) if not existing else 0
    newly_added=mark_new_teams(c,sid,priors) if not existing else 0
    newly_benched=register_benched_teams(c,sid,priors) if not existing else 0
    historical_copied=materialize_known_teams(c,sid,screen_players,current_signatures) if not existing else 0
    if not existing:
     persist_snapshot_owners(c,sid,screen_players,CAMPAIGN)
     sync_team_aliases(c,CAMPAIGN)
    if not existing:
     assert evaluated_stored==team_count
     c.execute('SELECT count(*) FROM simulation_teams WHERE snapshot_id=%s AND NOT is_benched AND NOT is_historical',(sid,));assert c.fetchone()[0]==team_count-newly_benched
    usage_payload = precompute_player_usage(c,sid,root/'provenance'/'player-usage.sql') if usage_required(sid) else None
    if dry_run:
     db.rollback();print(json.dumps({'catalogueValidated':sid,'builds':build_count,'teams':team_count,'transactionRolledBack':True,'liveSnapshotChanged':False}),flush=True);return priors
    c.execute('INSERT INTO cm_daily_priors(campaign_id,study_date,priors,snapshot_id) VALUES(%s,%s,%s,%s) ON CONFLICT(campaign_id,study_date) DO UPDATE SET priors=excluded.priors,snapshot_id=excluded.snapshot_id',(CAMPAIGN,state['date'],Json(priors),sid))
    activate_cm20_snapshot(c,sid)
    publish_usage_and_activate_manifest(output, snapshot, usage_payload)
    state.update(published=True,snapshotId=sid,phase='published');c.execute('UPDATE cm_daily_runs SET state=%s,updated_at=now() WHERE campaign_id=%s AND study_date=%s',(Json(state),CAMPAIGN,state['date']))
 print(json.dumps({'published':sid,'builds':build_count,'teams':team_count}),flush=True)
 return priors

def publish(db,root,output,state,status,dry_run=False):
 assert state.get('publicationMode')!='preview' or dry_run,'Preview publication is forbidden; explicit review is required'
 if (output/'snapshot-inputs.private.sqlite').exists():return _publish_streaming(db,root,output,state,status,dry_run)
 snapshot=read(output/'manifest.json')['snapshots'][0];sid=snapshot['snapshotId'];folder=output/'data'/sid
 report=read(output/'validation.json');expected_races=expected_full_races(state,report.get('races'))
 assert report['races']==expected_races and report['wins']==expected_races and report['runnerExposures']==expected_races*9
 if not dry_run:assert read(output/'archive.json')['snapshotId']==sid
 inputs=read(output/'lobby-inputs.private.json')['teams']
 card_names=read(folder/'summary.json')['cards']
 details={}
 for p in sorted((folder/'teams').glob('*.gz')):details.update(json.loads(gzip.decompress(p.read_bytes()))['teams'])
 assert len(details)==report['teams']
 builds={};teams=[]
 for tid,t in details.items():
  inp=inputs[tid];ids=[];names=[]
  for b,r,card in zip(t['members'],inp['runners'],inp['cards'],strict=True):
   h=campaign_horse(r,card);bid=hashlib.sha256(json.dumps([card,b['style'],h],sort_keys=True,separators=(',',':')).encode()).hexdigest();ids.append(bid)
   summary_card=card_names[str(card)];name=summary_card['name']+' · '+summary_card['outfit'];names.append(name)
   builds[bid]=(sid,bid,Json(h),b['score'],card,card//100,b['racingStyle'],name,Json({k:v for k,v in b.items() if k!='id'}))
  assert t['n']>0 and sum(t['memberWins'])==t['wins']<=t['n']
  teams.append((sid,tid,t['owner']['id'],' / '.join(names),ids,[b['card'] for b in t['members']],[b['chara'] for b in t['members']],[b['style'] for b in t['members']],' '.join(names+[str(b['card']) for b in t['members']]).lower(),t['n'],t['wins'],t['memberWins']))
 assert sum(t[9] for t in teams)==expected_races*3 and sum(t[10] for t in teams)==expected_races
 aggregates=_snapshot_aggregates(sid,folder,snapshot)
 # Priors are private selection state, never public owner/viewer mappings.
 players,screen_catalog=_catalog_rows(root/state['screenFolder']);full_players,full_catalog=_catalog_rows(root/'full');owned={}
 for _,owner,signature in screen_catalog:owned.setdefault(owner,[]).append(signature)
 hmac_key=ensure_campaign_team_id_key(db,CAMPAIGN) if state.get('teamIdScheme')==TEAM_ID_SCHEME_HMAC_V2 else None
 selected={};evidence={}
 for team_id,owner,signature in full_catalog:
  public_id=_public_team_id(state,sid,team_id,full_players[owner],signature,hmac_key);metrics=details[public_id]
  evidence.setdefault(owner,[]).append({'teamId':public_id,'signature':signature,'rate':metrics['wins']/metrics['n'],'n':metrics['n'],'ci':metrics['ci']})
 benched={}
 for o,values in evidence.items():
  selected[o],benched[o]=publication_selection(values,MAX_RETAINED_TEAMS_PER_OWNER if state.get('selectionPolicy')=='full-run-first-v1' else LEGACY_MAX_RETAINED_TEAMS_PER_OWNER)
  assert selected[o]
 priors={'date':state['date'],'policyHash':state['policyHash'],'engineIdentity':identity(status),'engineBinary':status['binary'],'engineResources':status['resources'],'owners':[{'viewerId':players[o],'catalogueSignatures':sorted(sigs),'selectedSignatures':sorted(selected[o]),'publicationEvidence':evidence[o],'benchedEvidence':benched[o]} for o,sigs in owned.items()]}
 with db:
  with db.cursor() as c:
   c.execute('SET LOCAL statement_timeout = \'5min\'')
   c.execute('SELECT enabled,source_manifest_sha256,public_metadata FROM simulation_snapshots WHERE snapshot_id=%s',(sid,));existing=c.fetchone()
   if existing and state.get('overwriteExisting'):
    _delete_snapshot_for_overwrite(c,sid)
    existing=None
   if existing:assert existing[1]==snapshot['sourceSha256'] and existing[2]==snapshot,'Existing snapshot differs; refusing to overwrite'
   if not existing:
    base=snapshot_base(CAMPAIGN)
    c.execute('INSERT INTO simulation_snapshots(snapshot_id,description,base_input,source_manifest_sha256,public_metadata,enabled) VALUES(%s,%s,%s,%s,%s,false)',(sid,snapshot['label'],Json(base),snapshot['sourceSha256'],Json(snapshot)))
    execute_values(c,'INSERT INTO simulation_builds(snapshot_id,build_id,input,popularity_score,card_id,chara_id,running_style,display_name,public_data) VALUES %s',list(builds.values()),page_size=250)
    execute_values(c,'INSERT INTO simulation_teams(snapshot_id,team_id,owner_key,display_name,member_build_ids,member_card_ids,member_chara_ids,member_styles,search_document,evaluation_races,team_wins,member_wins) VALUES %s',teams,page_size=150)
    execute_values(c,'INSERT INTO simulation_aggregate_payloads(snapshot_id,aggregate_key,payload) VALUES %s',aggregates,page_size=20)
   c.execute('SELECT count(*),sum(evaluation_races),sum(team_wins) FROM simulation_teams WHERE snapshot_id=%s AND NOT is_benched AND NOT is_historical',(sid,));assert c.fetchone()==(len(teams),expected_races*3,expected_races)
   current_signatures={str(owner['viewerId']):{v['signature'] for v in owner.get('publicationEvidence',[])} for owner in priors['owners']}
   evaluated_stored=persist_evaluated_teams(c,sid,priors) if not existing else 0
   newly_added=mark_new_teams(c,sid,priors) if not existing else 0
   newly_benched=register_benched_teams(c,sid,priors) if not existing else 0
   historical_copied=materialize_known_teams(c,sid,players,current_signatures) if not existing else 0
   if not existing:
    persist_snapshot_owners(c,sid,players,CAMPAIGN)
    sync_team_aliases(c,CAMPAIGN)
   if not existing:
    assert evaluated_stored==len(teams)
    c.execute('SELECT count(*) FROM simulation_teams WHERE snapshot_id=%s AND NOT is_benched AND NOT is_historical',(sid,));assert c.fetchone()[0]==len(teams)-newly_benched
   usage_payload = precompute_player_usage(c,sid,root/'provenance'/'player-usage.sql') if usage_required(sid) else None
   if dry_run:
    db.rollback()
    print(json.dumps({'catalogueValidated':sid,'builds':len(builds),'teams':len(teams),'transactionRolledBack':True,'liveSnapshotChanged':False}),flush=True)
    return priors
   c.execute('INSERT INTO cm_daily_priors(campaign_id,study_date,priors,snapshot_id) VALUES(%s,%s,%s,%s) ON CONFLICT(campaign_id,study_date) DO UPDATE SET priors=excluded.priors,snapshot_id=excluded.snapshot_id',(CAMPAIGN,state['date'],Json(priors),sid))
   activate_cm20_snapshot(c,sid)
   publish_usage_and_activate_manifest(output, snapshot, usage_payload)
   state.update(published=True,snapshotId=sid,phase='published')
   c.execute('UPDATE cm_daily_runs SET state=%s,updated_at=now() WHERE campaign_id=%s AND study_date=%s',(Json(state),CAMPAIGN,state['date']))
 print(json.dumps({'published':sid,'builds':len(builds),'teams':len(teams)}),flush=True)
 return priors

def closed_weak_pool(root,state,upper_rate_threshold=.01,evidence=None,hmac_key=None):
 """Find low-rate teams whose wins never escape the low-rate pool."""
 sid=CAMPAIGN+'-'+state['date'];performers=root/'snapshot'/'data'/sid/'performers.json.gz'
 result=root/'full'/'result.sqlite'
 by_owner_sig=None
 if evidence is None:
  metrics={}
  shards=sorted(performers.parent.joinpath('teams').glob('*.json.gz'))
  for shard in shards:
   with gzip.open(shard,'rt') as f:
    for tid,t in json.load(f)['teams'].items():metrics[tid]={'wins':t['wins'],'n':t['n'],'ci':t['ci']}
  if not shards: # Compatibility for legacy compact diagnostic fixtures.
   with gzip.open(performers,'rt') as f:metrics={t['id']:t for t in json.load(f)['teams']}
 else:
  by_owner_sig={(str(owner['viewerId']),e['signature']):{'wins':round(e['rate']*e['n']),'n':e['n'],'ci':e['ci']}
                for owner in evidence['owners'] for e in owner.get('publicationEvidence',[])}
 owners,_=_catalog_rows(root/'full') if (by_owner_sig is not None or state.get('teamIdScheme')==TEAM_ID_SCHEME_HMAC_V2) else ({},[])
 with contextlib.closing(sqlite3.connect(f'file:{result}?mode=ro',uri=True)) as sql:
  teams={row[0]:{'ownerIndex':row[1],'signature':row[2]} for row in sql.execute('SELECT id,owner_index,signature FROM teams')}
  for team_id,team in teams.items():
   if by_owner_sig is not None:
    metric=by_owner_sig[(str(owners[team['ownerIndex']]),team['signature'])]
   else:
    public_id=_public_team_id(state,sid,team_id,owners.get(team['ownerIndex']),team['signature'],hmac_key)
    metric=metrics[public_id]
   team.update(wins=metric['wins'],n=metric['n'],ci=metric['ci'])
  initial={team_id for team_id,team in teams.items() if team['ci'][1]<upper_rate_threshold}
  # Disk-backed graph and small result chunks keep RAM independent of race count.
  with tempfile.TemporaryDirectory(prefix='weak-pool-',dir=root) as tmp:
   with contextlib.closing(sqlite3.connect(str(pathlib.Path(tmp)/'edges.sqlite'))) as graph:
    graph.execute('PRAGMA cache_size=-4096')
    graph.execute('CREATE TABLE edges(winner INTEGER,opponent INTEGER,PRIMARY KEY(winner,opponent)) WITHOUT ROWID')
    graph.execute('CREATE TABLE pool(id INTEGER PRIMARY KEY)')
    graph.executemany('INSERT INTO pool VALUES(?)',((i,) for i in initial))
    if initial:
     cursor=sql.execute('SELECT team0,team1,team2,finishing_order FROM matchups')
     while chunk:=cursor.fetchmany(10000):
      edges=[]
      for a,b,c,order in chunk:
       slots=(a,b,c);winner=slots[order[0]//3]
       if winner in initial:edges.extend((winner,opponent) for opponent in slots if opponent!=winner)
      graph.executemany('INSERT OR IGNORE INTO edges VALUES(?,?)',edges)
      graph.commit()
     cursor.close()
    while graph.execute('DELETE FROM pool WHERE id IN (SELECT winner FROM edges LEFT JOIN pool opponent ON opponent.id=edges.opponent WHERE opponent.id IS NULL)').rowcount:
     pass
    pool={row[0] for row in graph.execute('SELECT id FROM pool')}
 audit={'date':state['date'],'upperWinRateThreshold':upper_rate_threshold,'initialTeams':len(initial),'closedPoolTeams':len(pool),
        'closedPoolWinningTeams':sum(teams[i]['wins']>0 for i in pool),'closedPoolWins':sum(teams[i]['wins'] for i in pool),
        'closedPoolAppearances':sum(teams[i]['n'] for i in pool),'closedPoolOwners':len({teams[i]['ownerIndex'] for i in pool})}
 write(root/'weak-pool-audit.private.json',audit)
 return [{'ownerIndex':teams[i]['ownerIndex'],'signature':teams[i]['signature'],'wins':teams[i]['wins'],'n':teams[i]['n'],
          'reason':f'95% upper win-rate bound below {upper_rate_threshold:.1%}; no wins outside closed weak pool'} for i in sorted(pool)]

def cm21_eligibility_exclusions(root,state,priors):
 """Full-run-only exact-signature exclusions, including a player's last team."""
 result={}
 owners,_=_catalog_rows(root/'full')
 for owner in priors['owners']:
  for e in owner.get('publicationEvidence',[]):
   if e['n']>0 and e['rate']==0:
    result[(str(owner['viewerId']),e['signature'])]={'viewerId':str(owner['viewerId']),
     'signature':e['signature'],'reason':ZERO_WIN_REASON,'wins':0,'n':e['n'],'ci':e['ci'],
     'date':state['date'],'sourceSnapshotId':CAMPAIGN+'-'+state['date'],'sourceTeamId':e['teamId']}
 by_signature={(str(owner['viewerId']),e['signature']):e for owner in priors['owners'] for e in owner.get('publicationEvidence',[])}
 for weak in closed_weak_pool(root,state,evidence=priors):
  key=(str(owners[weak['ownerIndex']]),weak['signature'])
  if key in result:continue # Preserve the clearer zero-win reason.
  e=by_signature[key]
  result[key]={'viewerId':key[0],**weak,'date':state['date'],'ci':e['ci'],
   'sourceSnapshotId':CAMPAIGN+'-'+state['date'],'sourceTeamId':e['teamId']}
 for owner in priors['owners']:
  owner['selectedSignatures']=[s for s in owner['selectedSignatures'] if (str(owner['viewerId']),s) not in result]
 return result

def persist_selection(db,root,state,priors):
 if state.get('selectionPolicy')=='full-run-first-v1':
  incoming=read(root/'priors.json')
  excluded={(str(e['viewerId']),e['signature']):e for e in incoming.get('excludedTeams',[]) if e.get('reason')!='retained-team cap'}
  for owner in priors['owners']:
   for e in owner.get('benchedEvidence',[]):
    assert e['reason'] in ('retained-team cap','95% interval separated from leader by more than 1 percentage point')
    if e['reason']=='retained-team cap':continue
    excluded[(str(owner['viewerId']),e['signature'])]={'viewerId':str(owner['viewerId']),
     'signature':e['signature'],'reason':e['reason'],'date':state['date'],
     'sourceSnapshotId':CAMPAIGN+'-'+state['date'],'sourceTeamId':e['teamId'],'ci':e['ci']}
  if _campaign_num(CAMPAIGN) >= 21:excluded.update(cm21_eligibility_exclusions(root,state,priors))
  priors.update(excludedOwners=[],excludedTeams=list(excluded.values()),selectionPolicy=state['selectionPolicy'],
   campaignStart=state['campaignStart'],eligibilityPolicy={
    'prescreen':'3 million races: new signatures plus up to 1 million paired cap-pause reviews',
    'firstFullRunGuaranteed':True,'teamBenchRule':'full-run leader lower 95% exceeds candidate upper 95% by more than 1 percentage point',
    'maxRetainedTeamsPerOwner':MAX_RETAINED_TEAMS_PER_OWNER,'capAppliedAfterFullRun':True,'capIsReversiblePause':True,
    'pausedReviewRacesPerTeam':500,'maximumPausedReviewsPerPlayerPerDay':None,
    'pausedReviewPriority':'never reviewed first; then oldest review; then historical lower 95% win-rate bound',
    'pausedReviewSharedReferences':True})
  if _campaign_num(CAMPAIGN) >= 21:priors['eligibilityPolicy'].update(
   zeroWins='exclude exact signature after full run, including final team',
   closedWeakPoolUpperRate=.01,closedWeakPoolRule='no wins outside the low-rate pool')
  if state.get('pausedReviewPolicy')=='competitive-v1':
   priors['eligibilityPolicy'].update(pausedReviewPolicy='competitive-v1',pausedReviewFirstPassBudget=500_000,
    pausedReviewContinuationBudget=500_000,pausedReviewRacesPerFinalist=1500,maximumReturningTeamsPerPlayer=2,
    admissionRule='observed rate within 1pp of reference; rank paired gain minus 1.645 SE; at most two returners')
  with db:
   with db.cursor() as c:
    if _campaign_num(CAMPAIGN) >= 21 and state.get('publicationMode')!='preview':sync_final_benches(c,CAMPAIGN,priors)
    c.execute('INSERT INTO cm_selection_state(campaign_id,campaign_start,study_date,policy_hash,engine_identity,state) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(campaign_id,campaign_start,study_date) DO UPDATE SET policy_hash=excluded.policy_hash,engine_identity=excluded.engine_identity,state=excluded.state',(CAMPAIGN,state['campaignStart'],state['date'],state['policyHash'],priors['engineIdentity'],Json(priors)))
  return
 if state.get('selectionPolicy')!='adaptive-v1':return
 incoming=read(root/'priors.json');old_excluded={str(v['viewerId']):v for v in incoming.get('excludedOwners',[])}
 old_excluded_teams={(str(v['viewerId']),v['signature']):v for v in incoming.get('excludedTeams',[])}
 # Exact zero-win signatures stay excluded even if they were a player's final
 # remaining team. A new signature restores the player without reviving the
 # known-zero team. Closed weak pools use the same signature-level mechanism.
 owners,_=_catalog_rows(root/state['screenFolder'])
 for owner in priors['owners']:
  key=str(owner['viewerId']);old_excluded.pop(key,None)
  for evidence in owner.get('benchedEvidence',[]):
   old_excluded_teams[(key,evidence['signature'])]={'viewerId':key,'signature':evidence['signature'],
    'reason':evidence['reason'],'wins':round(evidence['rate']*evidence['n']),'n':evidence['n'],
    'ci':evidence['ci'],'date':state['date'],'sourceSnapshotId':CAMPAIGN+'-'+state['date'],
    'sourceTeamId':evidence['teamId'],'rankByLowerBound':evidence['rankByLowerBound'],
    'leaderSignature':evidence['leaderSignature'],'intervalGap':evidence['intervalGap']}
  for evidence in owner.get('publicationEvidence',[]):
   if evidence['rate']==0:
    exclusion={'viewerId':key,'signature':evidence['signature'],
     'reason':'zero wins in full publication run','wins':0,'n':evidence['n'],'date':state['date']}
    if 'ci' in evidence:exclusion['ci']=evidence['ci']
    if 'teamId' in evidence:exclusion.update(sourceSnapshotId=CAMPAIGN+'-'+state['date'],sourceTeamId=evidence['teamId'])
    old_excluded_teams[(key,evidence['signature'])]=exclusion
 for weak in closed_weak_pool(root,state,evidence=priors):
  key=owners[weak['ownerIndex']];signature=weak['signature']
  old_excluded_teams[(key,signature)]={'viewerId':key,'signature':signature,'reason':weak['reason'],
   'wins':weak['wins'],'n':weak['n'],'date':state['date']}
 priors.update(excludedOwners=list(old_excluded.values()),excludedTeams=list(old_excluded_teams.values()),
               eligibilityPolicy={'zeroWins':'exclude exact signature without a flat exposure floor, including final team',
                'closedWeakPoolUpperRate':.01,'closedWeakPoolRule':'no wins outside the low-rate pool',
                'teamBenchRule':'final exact-signature bench when leader lower 95% exceeds candidate upper 95% by more than 1 percentage point',
                'maxRetainedTeamsPerOwner':LEGACY_MAX_RETAINED_TEAMS_PER_OWNER,'periodicResampling':False},
               selectionPolicy=state['selectionPolicy'],campaignStart=state['campaignStart'])
 with db:
  with db.cursor() as c:
   c.execute('INSERT INTO cm_selection_state(campaign_id,campaign_start,study_date,policy_hash,engine_identity,state) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(campaign_id,campaign_start,study_date) DO UPDATE SET policy_hash=excluded.policy_hash,engine_identity=excluded.engine_identity,state=excluded.state',(CAMPAIGN,state['campaignStart'],state['date'],state['policyHash'],priors['engineIdentity'],Json(priors)))

def cleanup_remote(state):
 assert state.get('published'),'Never clean unpublished simulation evidence'
 box = get_storagebox()
 for stage,record in state['jobs'].items():
  assert record['remoteFilename']==remote_name(state,stage),'Unowned remote job'
  box.cleanup_job(record['remoteFilename'], record['sha256'], f'-umamoe-{CAMPAIGN}-')

def build_skill_assets(db,root,full,output,state):
 """Build and attach the complete skill corpus before archive/publication."""
 _clean_stale_partials(output)
 snapshot=read(output/'manifest.json')['snapshots'][0];sid=snapshot['snapshotId']
 validation=read(output/'validation.json');skills=output/'skills.private';ready=skills/'ready.private.json'
 expected_races=expected_full_races(state,validation.get('races'))
 attached=output/'data'/sid/'skills'/'overview.json.gz'
 env={**os.environ,'CM_FULL_BUDGET':str(expected_races),'CM20_FULL_BUDGET':str(expected_races),'BACKFILL_ROOT':str(root),'SIMDATA_DAILY_SKILLS':'1','SIMDATA_SKILL_RESULT_ROOT':str(full),
  'SIMDATA_SKILL_OUTPUT':str(skills),'SIMDATA_CM_ID':CAMPAIGN,'BACKFILL_SNAPSHOT_ID':sid,
  'SIMDATA_SKILL_DECODER_DIR':str(root/'provenance'),
  'PYTHONPATH':str(root/'provenance')+os.pathsep+str(PKG_ROOT)+os.pathsep+os.environ.get('PYTHONPATH','')}
 aggregator=(root/'provenance'/'aggregate-snapshot-skills.py') if os.environ.get('CM_USE_FROZEN_SKILL_AGGREGATOR')=='1' else (PKG_ROOT/'aggregate_skills.py')
 if not aggregator.exists():aggregator=root/'provenance'/'aggregate-snapshot-skills.py'
 if not ready.exists():
  _run_subprocess([os.environ.get('CM20_PYTHON',os.sys.executable),'-u',str(aggregator)],cwd=PKG_ROOT,env=env)
 if not (attached.exists() and snapshot.get('skillAnalysis')):
  _run_subprocess([NODE,str(root/'provenance'/'tools'/'finalize-simdata-skill-assets.mjs')],cwd=PKG_ROOT,env={**env,'SIMDATA_PREVIEW_ROOT':str(output),'SIMDATA_SKILL_ROOT':str(skills)})
  snapshot=read(output/'manifest.json')['snapshots'][0]
 info=read(ready)
 assert snapshot.get('skillAnalysis',{}).get('schemaVersion')==2
 assert info['races']==validation['races']==expected_races and info['teams']==validation['teams']
 assert info['skills']>0 and info['activations']>0 and attached.exists()
 details=list((output/'data'/sid/'skills'/'details').glob('*.json.gz'));assert len(details)==info['skills']
 validation['skillAnalysis']={'schemaVersion':2,'skills':info['skills'],'activations':info['activations'],'detailFiles':len(details),'complete':True}
 write(output/'validation.json',validation)
 state.update(phase='skill-assets-ready',skillAnalysis=validation['skillAnalysis']);save(db,state)
 print(json.dumps({'date':state['date'],'phase':'skill-assets-ready',**validation['skillAnalysis']}),flush=True)

def prepare_full_stage(db,root,state,prepare_only=False):
 checkpoint=selection_checkpoint(root,state)
 if checkpoint:
  if prepare_only:return None
  retire_selected_screening(root,state)
  screen=root/state['screenFolder']
  return screen,read(screen/'remote-status.json'),root/'full'
 force=False if prepare_only else probe_engine(db,root,state)
 if state.get('selectionPolicy')=='adaptive-v1' and not prepare_only:
  import importlib.util
  spec=importlib.util.spec_from_file_location('frozen_adaptive_sampling',root/'provenance'/'adaptive_sampling.py');module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
  screen,status=module.run(__import__(__name__),db,root,state,force)
 else:
  screen=generate_screen(root,state,force)
  if prepare_only:return None
  status=collect(db,state,'screen-reset' if force else 'screen',screen)
 state['screenFolder']=screen.name;save(db,state)
 if state.get('probeEngine'):
  check_engine_compatibility(root,read(root/'probe'/'remote-status.json'),status,'probe-to-screen')
 if state.get('pausedReviewPolicy')=='competitive-v1':
  import importlib.util
  spec=importlib.util.spec_from_file_location('frozen_competitive_reviews',root/'provenance'/'competitive_reviews.py')
  competitive=importlib.util.module_from_spec(spec);spec.loader.exec_module(competitive)
  screen,status=competitive.run(__import__(__name__),db,root,state,screen,status)
  state['screenFolder']=screen.name;save(db,state)
 full=root/'full';full.mkdir(exist_ok=True)
 if not (full/'manifest.json').exists():
  cleanup_generated(full)
  budget=expected_full_races(state,configured_full_budget())
  run('build-cm20-publication.mjs',[full],CM_FULL_BUDGET=budget,CM20_FULL_BUDGET=budget,CM20_SCREEN_ROOT=screen,CM20_SELECTION_OVERRIDE=root/'adaptive-selection.private.json' if state.get('selectionPolicy')=='adaptive-v1' else '',CM20_FULL_RUN_FIRST=int(state.get('selectionPolicy')=='full-run-first-v1'),CM20_JOB_BASENAME=remote_name(state,'full').removesuffix('.sqlite.gz'))
 record_paused_reviews(db,root,state)
 if state.get('publicationMode')!='preview':
  selection_checkpoint(root,state,create=True)
  freed=retire_selected_screening(root,state)
  print(json.dumps({'phase':'selection-checkpoint-ready','retiredScreeningBytes':freed}),flush=True)
 return screen,status,full

def process(db,date,prepare_only=False,preview=False,overwrite=False):
 state=freeze(db,date,preview,overwrite=True) if overwrite else freeze(db,date,preview);root=safe_workspace(STATE_ROOT/'runs'/date)
 scheduling_keys=('enabled','start','end','cutoff_at_start')
 assert {k:v for k,v in state.get('eventConfig',CONFIG).items() if k not in scheduling_keys}=={k:v for k,v in CONFIG.items() if k not in scheduling_keys},'Frozen event configuration changed'
 if state.get('phase') in ('complete','failed','preview-ready'):return
 # A completed, archived publication no longer depends on raw prescreen files.
 # Validate the pinned publication inputs and resume directly, without generators,
 # downloads or duplicate remote submissions after incremental artifact retirement.
 if not state.get('published') and (root/'publication-checkpoint.json').exists():
  assert state.get('publicationMode')!='preview'
  os.environ['CM20_FROZEN_TOOL_ROOT']=str(root/'provenance'/'tools')
  os.environ['CM_RESOURCES_DIR']=state['resourceDir']
  os.environ['CM_RESOURCE_BUNDLE_SHA256']=state['resourceSha256']
  for name,sha in state['generatorSha256s'].items():assert digest(root/'provenance'/name)==sha
  assert verify_resource_bundle(state['resourceDir'], state['resourceSha256'])
  assert publication_checkpoint(root,state)
  if prepare_only:return
  retire_consumed_screening(root,state)
  priors=publish(db,root,root/'snapshot',state,read(root/'full'/'remote-status.json'))
  persist_selection(db,root,state,priors)
 if not state.get('published'):
  budget=expected_full_races(state,configured_full_budget())
  if state.get('phase')=='frozen':require_disk_space(STATE_ROOT,max(14*1024**3,budget*1500),'New daily run startup')
  if not (root/'selection-checkpoint.json').exists():require_disk_space(STATE_ROOT,max(6*1024**3,budget*600),'Full schedule generation')
  os.environ['CM20_FROZEN_TOOL_ROOT']=str(root/'provenance'/'tools')
  os.environ['CM_RESOURCES_DIR']=state['resourceDir']
  os.environ['CM_RESOURCE_BUNDLE_SHA256']=state['resourceSha256']
  for name,sha in state['generatorSha256s'].items():assert digest(root/'provenance'/name)==sha
  assert verify_resource_bundle(state['resourceDir'], state['resourceSha256'])
  prepared=prepare_full_stage(db,root,state,prepare_only)
  if prepared is None:return
  screen,status,full=prepared
  final_status=collect(db,state,'full',full)
  check_engine_compatibility(root,status,final_status,'selection-to-publication')
  if (root/'engine-changes.json').exists():
   state['engineChanges']=read(root/'engine-changes.json');save(db,state)
  output=root/'snapshot'
  _clean_stale_partials(output)
  if not (output/'validation.json').exists():
   expected_races=expected_full_races(state,final_status.get('races_completed'))
   env={**os.environ,**campaign_environment(CAMPAIGN),'CM_FULL_BUDGET':str(expected_races),'CM20_FULL_BUDGET':str(expected_races),'CM20_RESULT_ROOT':str(full),'CM20_OUTPUT_ROOT':str(output),'CM20_SNAPSHOT_ID':CAMPAIGN+'-'+date,'CM20_STUDY_DATE':date,'CM20_SNAPSHOT_LABEL':CAMPAIGN.upper()+' · '+date+' · '+format_race_count(expected_races)}
   if state.get('teamIdScheme')==TEAM_ID_SCHEME_HMAC_V2:
    env['CM_TEAM_ID_HMAC_KEY']=ensure_campaign_team_id_key(db,CAMPAIGN)
   _run_subprocess([os.environ.get('CM20_PYTHON',os.sys.executable),'-u',str(root/'provenance'/'tools'/'build-cm20-local-preview.py')],cwd=PKG_ROOT,env=env)
  run('finalize-cm20-local-preview.mjs',CM20_OUTPUT_ROOT=output,CM20_RESULT_ROOT=full)
  build_skill_assets(db,root,full,output,state)
  _clean_stale_partials(output)
  if state.get('publicationMode')!='preview' and not (output/'archive.json').exists():archive(output,state)
  if state.get('publicationMode')=='preview':
   priors=publish(db,root,output,state,final_status,dry_run=True)
   persist_selection(db,root,state,priors)
   state.update(phase='preview-ready',previewOutput=str(output),published=False)
   save(db,state)
   print(json.dumps({'date':date,'previewReady':True,'output':str(output),'liveSnapshotChanged':False,'intermediatesRetained':True}),flush=True)
   return
  publication_checkpoint(root,state,create=True)
  freed=retire_consumed_screening(root,state)
  print(json.dumps({'phase':'publication-checkpoint-ready','retiredScreeningBytes':freed}),flush=True)
  priors=publish(db,root,output,state,final_status)
  persist_selection(db,root,state,priors)
 retained=retain_full_input(root,state)
 if retained:
  save(db,state);print(json.dumps({'date':date,'fullInputRetained':retained['path'],'sha256':retained['sha256'],'bytes':retained['bytes']}),flush=True)
 cleanup_remote(state)
 cleanup_generated(root)
 for private_inputs in root.rglob('team-inputs.private.json'):
  private_inputs.unlink()
 # Captures were frozen for reproducibility; originals remain in PG.
 # Uploaded snapshot payloads live in R2 and PG; remove local duplicates while keeping small receipts.
 for p in (root/'captures').glob('*.json'):p.unlink()
 snapshot_dir=root/'snapshot'
 for stale_dir in (snapshot_dir/'skills.private',snapshot_dir/'data'):
  if stale_dir.exists():shutil.rmtree(stale_dir)
 legacy_inputs=snapshot_dir/'lobby-inputs.private.json'
 if legacy_inputs.exists():legacy_inputs.unlink()
 state['phase']='complete';save(db,state)
 print(json.dumps({'date':date,'complete':True,'intermediatesCleaned':True,'snapshotAssetsCleaned':True}),flush=True)

def main():
 _install_signal_handlers()
 parser=argparse.ArgumentParser();parser.add_argument('--date');parser.add_argument('--prepare-only',action='store_true');parser.add_argument('--preview',action='store_true');parser.add_argument('--cutoff');parser.add_argument('--overwrite',action='store_true')
 mode=parser.add_mutually_exclusive_group();mode.add_argument('--freeze-only',action='store_true');mode.add_argument('--drain',action='store_true');args=parser.parse_args()
 if args.preview:assert args.date and not args.drain and not args.freeze_only,'Preview requires an explicit date and manual execution'
 if args.cutoff:assert args.date and args.freeze_only,'Explicit cutoff requires --date and --freeze-only'
 if args.overwrite:assert not args.drain and not args.preview,'Overwrite cannot be combined with --drain or --preview'
 STATE_ROOT.mkdir(parents=True,exist_ok=True)
 today=dt.datetime.now(dt.UTC);date=args.date or (today.date() if today.hour>=8 else today.date()-dt.timedelta(days=1)).isoformat()
 assert dt.datetime.fromisoformat(date+'T08:00:00+00:00')<=today,'Cannot freeze a future cutoff'
 with contextlib.closing(connect()) as db:
  db.autocommit=True
  with db.cursor() as c:
   deadline=time.monotonic()+15.0
   if args.overwrite:
    while True:
     c.execute('SELECT pg_try_advisory_lock(%s,800) AND pg_try_advisory_lock(%s,801)',(CONFIG['event_id'],CONFIG['event_id']))
     if c.fetchone()[0]:break
     c.execute('SELECT pg_advisory_unlock(%s,800),pg_advisory_unlock(%s,801)',(CONFIG['event_id'],CONFIG['event_id']))
     if _shutdown_signal is not None:raise GracefulShutdown(_shutdown_signal)
     if time.monotonic()>=deadline:raise AssertionError('Daily job already running; refusing to overwrite')
     time.sleep(1.0)
   else:
    lock_key=801 if args.freeze_only else 800
    while True:
     c.execute('SELECT pg_try_advisory_lock(%s,%s)',(CONFIG['event_id'],lock_key))
     if c.fetchone()[0]:break
     if _shutdown_signal is not None:raise GracefulShutdown(_shutdown_signal)
     if time.monotonic()>=deadline:raise AssertionError('Daily job already running')
     time.sleep(1.0)
   if not args.overwrite and (args.drain or (not args.date and not args.freeze_only)):
    c.execute("SELECT study_date::text FROM cm_daily_runs WHERE campaign_id=%s AND state->>'phase' NOT IN ('complete','failed','preview-ready') AND COALESCE(state->>'publicationMode','live')!='preview' ORDER BY study_date LIMIT 1",(CAMPAIGN,));unfinished=c.fetchone()
    if unfinished:date=unfinished[0]
    elif args.drain:return
  db.autocommit=False
  try:
   if args.overwrite:reset_for_overwrite(db,date)
   if args.freeze_only:freeze(db,date,cutoff_override=args.cutoff,overwrite=args.overwrite)
   else:
    process(db,date,args.prepare_only,args.preview,overwrite=args.overwrite)
    if not args.prepare_only and not args.preview:
     try:retire_catalogues(db,apply=True)
     except Exception as error:
      db.rollback()
      print(json.dumps({'catalogueRetentionDeferred':True,'error':str(error)}),flush=True)
  except (GracefulShutdown,KeyboardInterrupt) as sig_err:
   db.rollback()
   sig=sig_err.args[0] if isinstance(sig_err,GracefulShutdown) and sig_err.args else (_shutdown_signal or signal.SIGINT)
   print(json.dumps({'date':date,'interrupted':True,'resumable':True,'signal':sig,'previousSnapshotRetained':True}),flush=True)
   raise SystemExit(143 if sig==getattr(signal,'SIGTERM',15) else 130)
  except (TerminalFailure,AssertionError,subprocess.CalledProcessError) as error:
   db.rollback()
   if _shutdown_signal is not None or (isinstance(error,subprocess.CalledProcessError) and is_signal_exit(error.returncode)):
    print(json.dumps({'date':date,'interrupted':True,'resumable':True,'returncode':getattr(error,'returncode',None),'previousSnapshotRetained':True}),flush=True)
    raise SystemExit(143)
   with db.cursor() as c:
    c.execute('SELECT state FROM cm_daily_runs WHERE campaign_id=%s AND study_date=%s',(CAMPAIGN,date));row=c.fetchone()
   if row:
    state=row[0];state.update(phase='failed',failure=str(error),failedAt=dt.datetime.now(dt.UTC).isoformat());save(db,state)
   print(json.dumps({'date':date,'failed':True,'reason':str(error),'previousSnapshotRetained':True}),flush=True)
   raise SystemExit(65)
if __name__=='__main__':main()
