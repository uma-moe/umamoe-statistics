"""Checkpointed local artifact retirement; never touches remote jobs or public data."""
import hashlib,json,pathlib

def read(path):return json.loads(pathlib.Path(path).read_text())
def digest(path):
 with pathlib.Path(path).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def write(path,value):
 path=pathlib.Path(path);temp=path.with_name(path.name+'.partial')
 temp.write_text(json.dumps(value,separators=(',',':'))+'\n');temp.replace(path)

def checked_path(root,path):
 root=pathlib.Path(root).resolve();path=pathlib.Path(path)
 if path.is_symlink():raise ValueError('Refusing symlink artifact')
 path=path.resolve()
 if path==root or not path.is_relative_to(root):raise ValueError('Artifact escapes run workspace')
 return path

def retire_paths(root,paths,reason):
 """Record exact targets before unlinking. Repeat calls are safe."""
 root=pathlib.Path(root).resolve();log=root/'artifact-retirement.json'
 audit=read(log) if log.exists() else {'schemaVersion':1,'files':{}}
 targets=[]
 for raw in paths:
  path=checked_path(root,raw)
  if not path.exists():continue
  if not path.is_file():raise ValueError('Only individual files may be retired')
  key=path.relative_to(root).as_posix()
  audit['files'][key]={'bytes':path.stat().st_size,'reason':reason}
  targets.append(path)
 write(log,audit)
 total=0
 for path in targets:total+=path.stat().st_size;path.unlink()
 return total

def local_result_status(folder,record):
 folder=pathlib.Path(folder);receipt=folder/'local-result-verification.json'
 if not receipt.exists():return None
 value=read(receipt);status=read(folder/'remote-status.json')
 assert value['inputSha256']==record['sha256'] and value['races']==record['races']
 assert status['state']=='done' and status['input_sha256']==record['sha256']
 assert status['races_completed']==record['races'] and status['result_sha256']==value['remoteResultSha256']
 result=checked_path(folder,folder/'result.sqlite')
 assert result.stat().st_size==value['resultBytes'] and digest(result)==value['resultSqliteSha256'],'Verified local result changed'
 return status

def retire_verified_transport(folder,record,retain_input=False):
 folder=pathlib.Path(folder);verified=read(folder/'input-verification.json');status=read(folder/'remote-status.json')
 assert verified['allInputRowsUnchanged'] and verified['races']==record['races']
 assert status['state']=='done' and status['input_sha256']==record['sha256'] and status['races_completed']==record['races']
 name=record['localFilename'];assert name.endswith('.sqlite.gz') and pathlib.Path(name).name==name
 result=checked_path(folder,folder/'result.sqlite');assert result.is_file()
 receipt=folder/'local-result-verification.json'
 if receipt.exists():local_result_status(folder,record)
 else:
  # This receipt is only created after exact returned-input/integrity verification.
  write(receipt,{'inputSha256':record['sha256'],'races':record['races'],
   'resultSqliteSha256':digest(result),'resultBytes':result.stat().st_size,'remoteResultSha256':status['result_sha256']})
 targets=[folder/'result.sqlite.gz']
 if not retain_input:
  write(folder/'input-cleanup.json',read(receipt))
  targets.extend([folder/name,folder/name.removesuffix('.gz')])
 return retire_paths(folder,targets,'verified result retained; transport/input copies redundant')

def _expected_full_races(state,fallback=None):
 races=state.get('fullBudget') or state.get('jobs',{}).get('full',{}).get('races') or fallback
 assert isinstance(races,int) and not isinstance(races,bool) and races>0,f'Invalid full race budget: {races!r}'
 return races

def publication_checkpoint(root,state,create=False):
 """Pin all publication inputs; raw screening results are no longer dependencies."""
 root=pathlib.Path(root);path=root/'publication-checkpoint.json'
 if path.exists():
  value=read(path)
  assert value['date']==state['date'] and value['nonce']==state['nonce']
  assert value['fullInputSha256']==state['jobs']['full']['sha256']
  for name,sha in value['files'].items():assert digest(checked_path(root,root/name))==sha,'Publication checkpoint changed: '+name
  return value
 if not create:return None
 output=root/'snapshot';validation=read(output/'validation.json');archive=read(output/'archive.json')
 status=read(root/'full'/'remote-status.json');record=state['jobs']['full']
 expected_races=_expected_full_races(state,record.get('races'))
 assert record['races']==expected_races
 assert validation['races']==validation['wins']==expected_races and validation['runnerExposures']==expected_races*9
 assert validation['skillAnalysis']['complete'] and archive['snapshotId']==f"{state['campaign']}-{state['date']}"
 assert status['state']=='done' and status['input_sha256']==record['sha256'] and status['races_completed']==expected_races
 screen=root/state['screenFolder']
 assert screen.resolve().parent==root.resolve()
 files=[root/'full'/'result.sqlite',root/'full'/'manifest.json',root/'full'/'remote-status.json',screen/'remote-status.json']
 for folder in (root/'full',screen):
  catalogue=folder/'team-catalog.private.sqlite'
  if not catalogue.exists():catalogue=folder/'team-catalog.private.json'
  assert catalogue.is_file();files.append(catalogue)
 files.extend(p for p in output.rglob('*') if p.is_file())
 assert (output/'snapshot-inputs.private.sqlite').exists() or (output/'lobby-inputs.private.json').exists()
 value={'schemaVersion':1,'date':state['date'],'nonce':state['nonce'],'fullInputSha256':record['sha256'],
  'files':{checked_path(root,p).relative_to(root.resolve()).as_posix():digest(p) for p in files}}
 write(path,value);return value

def retire_consumed_screening(root,state):
 root=pathlib.Path(root);assert publication_checkpoint(root,state)
 targets=[]
 for folder in root.iterdir():
  if not folder.is_dir() or not (folder.name=='probe' or folder.name.startswith('screen')):continue
  checked_path(root,folder)
  for path in folder.iterdir():
   if path.name.startswith('team-catalog.'):continue # Needed for publication and priors.
   if path.is_file() and path.name.endswith(('.sqlite','.sqlite.gz')):targets.append(path)
 # The frozen capture manifest and PostgreSQL originals remain; no generator is
 # rerun beyond the verified publication checkpoint.
 for folder in (root/'captures',root/'probe-captures'):
  if folder.exists():targets.extend(folder.glob('*.json'))
 return retire_paths(root,targets,'publication inputs checkpointed; screening/capture copies consumed')

def selection_checkpoint(root,state,create=False):
 """Pin the finished full schedule so retries never need raw screening again."""
 root=pathlib.Path(root);path=root/'selection-checkpoint.json'
 if path.exists():
  value=read(path)
  assert value['date']==state['date'] and value['nonce']==state['nonce']
  assert value['screenFolder']==state['screenFolder']
  for name,sha in value['files'].items():
   assert digest(checked_path(root,root/name))==sha,'Selection checkpoint changed: '+name
  return value
 if not create:return None
 full=root/'full';manifest=read(full/'manifest.json')
 expected_races=_expected_full_races(state,manifest.get('races'))
 assert manifest['races']==expected_races
 verified=read(full/'schedule-verification.json')
 assert verified['races']==expected_races and verified['allGeneratedTriplesDistinctPlayers']
 assert verified['playerQuotasVerified'] and verified['withinPlayerIdeaQuotasVerified']
 assert verified['foreignKeysValid'] and verified['sqliteIntegrity']=='ok'
 screen=checked_path(root,root/state['screenFolder'])
 assert read(screen/'remote-status.json')['state']=='done'
 files=[full/'manifest.json',full/'schedule-verification.json',full/'selection.json',
        screen/'manifest.json',screen/'remote-status.json']
 for folder in (full,screen):
  catalogue=folder/'team-catalog.private.sqlite'
  if not catalogue.exists():catalogue=folder/'team-catalog.private.json'
  assert catalogue.is_file();files.append(catalogue)
 if (full/'review-decisions.json').exists():files.append(full/'review-decisions.json')
 # Exact input bytes must match the schedule's recorded hash before originals
 # used to generate it are retired. Subsequent collect() verifies returned rows.
 record=state.get('jobs',{}).get('full')
 if record:
  input_path=full/record['localFilename']
  assert digest(input_path)==record['sha256']
 else:
  inputs=list(full.glob('-*.sqlite'));assert len(inputs)==1,'One frozen full schedule required'
  input_path=inputs[0]
  assert digest(input_path)==manifest['sqliteSha256']
 value={'schemaVersion':1,'date':state['date'],'nonce':state['nonce'],
  'screenFolder':state['screenFolder'],
  'files':{checked_path(root,p).relative_to(root.resolve()).as_posix():digest(p) for p in files}}
 write(path,value);return value

def retire_selected_screening(root,state):
 """The frozen full schedule and pinned metadata replace raw screening inputs."""
 root=pathlib.Path(root);assert selection_checkpoint(root,state)
 targets=[]
 for folder in root.iterdir():
  if not folder.is_dir() or not (folder.name=='probe' or folder.name.startswith('screen')):continue
  checked_path(root,folder)
  for path in folder.iterdir():
   if path.name.startswith('team-catalog.'):continue
   if path.is_file() and (path.name.endswith(('.sqlite','.sqlite.gz')) or path.name=='team-inputs.private.json'):
    targets.append(path)
 for folder in (root/'captures',root/'probe-captures'):
  if folder.exists():targets.extend(folder.glob('*.json'))
 return retire_paths(root,targets,'full schedule checkpointed; raw screening and capture copies consumed')
