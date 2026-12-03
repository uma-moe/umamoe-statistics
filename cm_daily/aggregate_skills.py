"""Private final-only skill/style export. No raw events or owner IDs exported."""
import collections,contextlib,gzip,json,pathlib,sqlite3,sys,time,os
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parent))
import pipeline as p
from resources import load_skills,resolve_course_distance
sys.path.insert(0,os.environ.get('SIMDATA_SKILL_DECODER_DIR',str(pathlib.Path(__file__).parent/'skill_decoder')))
from decode_bulk_skills import decodeActivations
root=p.safe_workspace(pathlib.Path(os.environ.get('BACKFILL_ROOT',p.STATE_ROOT/'runs'/'backfill-cm16-post-20260918')))
daily=os.environ.get('SIMDATA_DAILY_SKILLS')=='1'
state=p.read(root/'state.private.json') if (root/'state.private.json').exists() else {}
if not daily:assert state['phase']=='backfill-results-ready'
result_root=pathlib.Path(os.environ.get('SIMDATA_SKILL_RESULT_ROOT',root/'full'))
result_manifest=p.read(result_root/'manifest.json')
catalog_manifest=p.read(root/'catalog-manifest.private.json') if (root/'catalog-manifest.private.json').exists() else {}
cm_id=os.environ.get('SIMDATA_CM_ID',catalog_manifest.get('cmId','cm20'))
setup=result_manifest.get('setup',catalog_manifest.get('setup'));assert setup
course_distance=resolve_course_distance(course_id=result_manifest.get('courseId'),race_instance_id=setup['race_instance_id'])
limit=int(os.environ.get('CM16_SKILL_PREVIEW_LIMIT','0'));assert limit in (0,100000)
grouped=os.environ.get('CM16_SKILL_GROUPED','1')=='1'
destination=pathlib.Path(os.environ.get('SIMDATA_SKILL_OUTPUT',root/(('skill-preview-grouped-sample' if limit else 'skill-preview-grouped') if grouped else ('skill-preview-sample' if limit else 'skill-preview'))));destination.mkdir(parents=True,exist_ok=True)
snapshot=os.environ.get('BACKFILL_SNAPSHOT_ID',f'{cm_id}-{root.name.rsplit("-",1)[-1]}-grouped-'+('100k' if limit else '10m')) if grouped else f'{cm_id}-private'
rosters={};owner_bits={};stats={};bins={};group_stats={};group_bins={};group_owners={};population=collections.defaultdict(lambda:[0,0]);variants=collections.defaultdict(set)
skill_data=load_skills() if grouped else {}
EXCLUDED_RUNNER_SKILLS=frozenset((110071,910071))
FORBIDDEN_REPEAT_SKILLS=frozenset((200361,))
def include_runner_in_skill_aggregates(skill_ids):return EXCLUDED_RUNNER_SKILLS.isdisjoint(skill_ids)
def family(skill):
 base=skill//10
 return base-80000 if 90000<=base<100000 else base
with contextlib.closing(sqlite3.connect((result_root/'result.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
 db.execute('PRAGMA cache_size=-8192')
 owner_values=sorted({owner for owner, in db.execute('SELECT DISTINCT owner_index FROM teams')});owners={owner:i for i,owner in enumerate(owner_values)}
 for i,owner,raw in db.execute('SELECT id,owner_index,runners_json FROM teams'):
  roster=[];bit=1<<owners[owner]
  for runner in json.loads(raw):
   style=runner['running_style']
   if style=='Nige' and any(s['skill_id']==202051 for s in runner['skills']):style='Oonige'
   ids=tuple(s['skill_id'] for s in runner['skills']);assert len(ids)==len(set(ids))
   included=include_runner_in_skill_aggregates(ids);roster.append((style,ids,included))
   if not included:continue
   for skill in ids:
    key=(skill,style);owner_bits[key]=owner_bits.get(key,0)|bit
    stats.setdefault(key,[0]*8);bins.setdefault(key,{})
    if grouped:variants[family(skill)].add(skill)
   if grouped:
    for group in {family(skill) for skill in ids}:
     key=(group,style);group_owners[key]=group_owners.get(key,0)|bit
     group_stats.setdefault(key,[0]*8);group_bins.setdefault(key,{})
  rosters[i]=tuple(roster)
 expected_teams=result_manifest.get('selectedTeams',result_manifest.get('teams',len(rosters)))
 assert len(rosters)==expected_teams
 races=0;activations=0;decoded_activations=0;included_runner_observations=0;included_individual_wins=0;started=time.monotonic()
 for a,b,c,order,blob in db.execute('SELECT team0,team1,team2,finishing_order,skill_activations FROM matchups ORDER BY id LIMIT ?',(limit or -1,)):
  assert sorted(order)==list(range(9));decoded=decodeActivations(blob)
  for source,events in enumerate(decoded):
   style,skills,included=rosters[(a,b,c)[source//3]][source%3];by_skill=collections.defaultdict(list)
   for index,distance,_forcing_skill_id in events:
    assert 0<=index<len(skills) and 0<=distance<=course_distance
    decoded_activations+=1
    if included:by_skill[index].append(distance);activations+=1
   if not included:continue
   own_win=source==order[0];team_win=source//3==order[0]//3
   included_runner_observations+=1;included_individual_wins+=own_win
   if grouped:
    population[style][0]+=1;population[style][1]+=own_win
    positions_by_group=collections.defaultdict(list)
    for index,skill in enumerate(skills):positions_by_group[family(skill)].extend(by_skill.get(index,()))
    for group,positions in positions_by_group.items():
     key=(group,style);values=group_stats[key];active=bool(positions)
     values[0]+=1;values[1]+=active;values[2]+=len(positions);values[3]+=len(positions)>=2
     values[4 if active else 5]+=own_win;values[6 if active else 7]+=team_win
     histogram=group_bins[key]
     for distance in positions:
      bucket=-1 if distance==0 else min(99,distance*100//course_distance)
      histogram.setdefault(bucket,[0]*4)[0]+=1
     if active:
      bucket=-1 if min(positions)==0 else min(99,min(positions)*100//course_distance)
      cell=histogram.setdefault(bucket,[0]*4);cell[1]+=1;cell[2]+=own_win;cell[3]+=team_win
   for index,skill in enumerate(skills):
    key=(skill,style);values=stats[key];positions=by_skill.get(index,());active=bool(positions)
    values[0]+=1;values[1]+=active;values[2]+=len(positions);values[3]+=len(positions)>=2
    values[4 if active else 5]+=own_win;values[6 if active else 7]+=team_win
    histogram=bins[key]
    for distance in positions:
     bucket=-1 if distance==0 else min(99,distance*100//course_distance)
     histogram.setdefault(bucket,[0]*4)[0]+=1
    if active:
     first=min(positions);bucket=-1 if first==0 else min(99,first*100//course_distance)
     cell=histogram.setdefault(bucket,[0]*4);cell[1]+=1;cell[2]+=own_win;cell[3]+=team_win
  races+=1
  if races%100000==0:print(json.dumps({'aggregated':races,'activations':activations,'elapsedSeconds':round(time.monotonic()-started)}),flush=True)
expected_races=result_manifest['races'] if os.environ.get('CM20_ALLOW_SMALL_TEST')=='1' else 10000000
assert races==(limit or expected_races)
if not limit and (result_root/'skill-validation.json').exists():assert decoded_activations==p.read(result_root/'skill-validation.json')['activations']
if grouped:
 assert sum(v[0] for v in population.values())==included_runner_observations
 assert sum(v[1] for v in population.values())==included_individual_wins
 assert sum(v[2] for v in group_stats.values())==activations
 for (group,style),v in group_stats.items():
  assert v[1]<=v[0]<=population[style][0]
  assert 0<=v[4]<=v[1] and v[4]<=population[style][1]
for (skill,style),values in stats.items():
 if skill in FORBIDDEN_REPEAT_SKILLS:
  assert values[3]==0,f'{skill} repeated for {style} after forced-proc runners were excluded'
exact_stats=stats;exact_bins=bins
representatives={group:max(ids,key=lambda s:(not 900000<=s<1000000,skill_data.get(s,{}).get('rarity',0),s)) for group,ids in variants.items()} if grouped else {}
if grouped:
 stats={(representatives[g],style):v for (g,style),v in group_stats.items()}
 bins={(representatives[g],style):v for (g,style),v in group_bins.items()}
 owner_bits={(representatives[g],style):v for (g,style),v in group_owners.items()}
rows=[];all_bits=collections.defaultdict(int)
for (skill,style),values in sorted(stats.items()):
 assert values[1]<=values[0] and values[3]<=values[1]
 assert sum(v[0] for v in bins[(skill,style)].values())==values[2]
 assert sum(v[1] for v in bins[(skill,style)].values())==values[1]
 rows.append([skill,style,owner_bits[(skill,style)].bit_count(),*values]);all_bits[skill]|=owner_bits[(skill,style)]
def export(path,payload):
 data=json.dumps(payload,separators=(',',':')).encode();target=path.with_name(path.name+'.partial')
 with gzip.open(target,'wb',compresslevel=9) as f:f.write(data)
 target.replace(path)
export(destination/'overview.json.gz',{'schemaVersion':2 if grouped else 1,'snapshotId':snapshot,'cmId':cm_id,'races':races,'players':len(owners),'courseDistance':course_distance,'bucketCount':100,'columns':['skillId','style','players','owned','activated','procs','repeat','ownWinsActive','ownWinsInactive','teamWinsActive','teamWinsInactive'],'rows':rows,'allPlayerCounts':{str(s):v.bit_count() for s,v in all_bits.items()},**({'populationByStyle':dict(population),'variants':{str(representatives[g]):sorted(ids) for g,ids in variants.items()}} if grouped else {})})
details=destination/'details';details.mkdir(exist_ok=True)
for skill in sorted(all_bits):
 payload={'schemaVersion':2 if grouped else 1,'snapshotId':snapshot,'skillId':skill,'bucketCount':100,'courseDistance':course_distance,'columns':['bucket','procs','firstEntries','firstIndividualWins','firstTeamWins'],'styles':{style:[[i,*v] for i,v in sorted(bins[(s,style)].items())] for s,style in stats if s==skill}}
 if grouped:
  ids=variants[family(skill)]
  payload['variants']={str(v):{'rows':[[v,style,0,*counts] for (s,style),counts in exact_stats.items() if s==v],'styles':{style:[[i,*counts] for i,counts in sorted(exact_bins[(s,style)].items())] for s,style in exact_stats if s==v}} for v in sorted(ids)}
 export(details/f'{skill}.json.gz',payload)
status=p.read(result_root/'remote-status.json')
p.write(destination/'ready.private.json',{'snapshotId':snapshot,'races':races,'sample':bool(limit),'grouped':grouped,'teams':len(rosters),'activations':activations,'decodedActivations':decoded_activations,'includedRunnerObservations':included_runner_observations,'excludedRunnerObservations':9*races-included_runner_observations,'excludedRunnerSkills':sorted(EXCLUDED_RUNNER_SKILLS),'skills':len(all_bits),'overviewBytes':(destination/'overview.json.gz').stat().st_size,'detailBytes':sum(f.stat().st_size for f in details.glob('*.gz')),'engine':state.get('engine',p.identity(status)),'private':True})
print(json.dumps(p.read(destination/'ready.private.json')),flush=True)
