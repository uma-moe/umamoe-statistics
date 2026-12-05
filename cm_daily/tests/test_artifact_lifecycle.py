import ast,json,pathlib,sys,tempfile,unittest,types,os,gzip
from unittest.mock import patch
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parent.parent))
from artifact_lifecycle import digest,write,read,retire_paths,retire_verified_transport,local_result_status,publication_checkpoint,retire_consumed_screening,selection_checkpoint,retire_selected_screening

class ArtifactLifecycleTests(unittest.TestCase):
 def setUp(self):
  self.temp=tempfile.TemporaryDirectory();self.root=pathlib.Path(self.temp.name)/'run';self.root.mkdir()
 def tearDown(self):self.temp.cleanup()
 def stage(self,name='full',races=10_000_000):
  folder=self.root/name;folder.mkdir(exist_ok=True)
  record={'localFilename':'-input.sqlite.gz','sha256':'input-sha','races':races}
  for filename in ('result.sqlite','result.sqlite.gz','-input.sqlite','-input.sqlite.gz','team-catalog.private.sqlite'):(folder/filename).write_bytes(filename.encode())
  write(folder/'input-verification.json',{'allInputRowsUnchanged':True,'races':races})
  write(folder/'remote-status.json',{'state':'done','input_sha256':'input-sha','races_completed':races,'result_sha256':'remote-sha'})
  write(folder/'manifest.json',{'races':races})
  return folder,record
 def ready(self):
  full,record=self.stage();screen,_=self.stage('screen')
  output=self.root/'snapshot';output.mkdir()
  write(output/'validation.json',{'races':10_000_000,'wins':10_000_000,'runnerExposures':90_000_000,'skillAnalysis':{'complete':True}})
  write(output/'archive.json',{'snapshotId':'cm21-2026-10-25'})
  (output/'snapshot-inputs.private.sqlite').write_bytes(b'lobby-inputs')
  return {'date':'2026-10-25','campaign':'cm21','nonce':'unique','screenFolder':'screen','jobs':{'full':record}}
 def test_transport_retirement_is_verified_recoverable_and_idempotent(self):
  folder,record=self.stage();freed=retire_verified_transport(folder,record)
  self.assertGreater(freed,0)
  self.assertFalse((folder/'result.sqlite.gz').exists());self.assertFalse((folder/'-input.sqlite').exists())
  self.assertTrue((folder/'result.sqlite').exists());self.assertTrue((folder/'team-catalog.private.sqlite').exists())
  self.assertEqual(local_result_status(folder,record)['state'],'done')
  self.assertEqual(retire_verified_transport(folder,record),0)
  (folder/'result.sqlite').write_bytes(b'corrupt')
  with self.assertRaises(AssertionError):local_result_status(folder,record)
 def test_explicit_retained_input_is_preserved(self):
  folder,record=self.stage();retire_verified_transport(folder,record,retain_input=True)
  self.assertTrue((folder/'-input.sqlite.gz').exists());self.assertTrue((folder/'-input.sqlite').exists())
  self.assertFalse((folder/'result.sqlite.gz').exists())
 def test_no_deletion_without_verification(self):
  folder,record=self.stage();write(folder/'input-verification.json',{'allInputRowsUnchanged':False,'races':record['races']})
  with self.assertRaises(AssertionError):retire_verified_transport(folder,record)
  self.assertTrue((folder/'result.sqlite.gz').exists())
 def test_paths_must_stay_inside_run(self):
  outside=self.root.parent/'outside';outside.write_bytes(b'keep')
  for target in (self.root,outside,self.root/'..'/'outside'):
   with self.assertRaises(ValueError):retire_paths(self.root,[target],'invalid')
  self.assertTrue(outside.exists())
 def test_checkpoint_allows_consumed_screen_retirement_but_pins_publication_inputs(self):
  state=self.ready();(self.root/'captures').mkdir();(self.root/'captures'/'capture.json').write_bytes(b'capture')
  publication_checkpoint(self.root,state,create=True)
  self.assertGreater(retire_consumed_screening(self.root,state),0)
  self.assertFalse((self.root/'screen'/'result.sqlite').exists())
  self.assertFalse((self.root/'captures'/'capture.json').exists())
  self.assertTrue((self.root/'full'/'result.sqlite').exists())
  self.assertTrue((self.root/'snapshot'/'snapshot-inputs.private.sqlite').exists())
  self.assertTrue((self.root/'screen'/'team-catalog.private.sqlite').exists())
  self.assertTrue(publication_checkpoint(self.root,state))
  self.assertEqual(retire_consumed_screening(self.root,state),0)
  (self.root/'snapshot'/'snapshot-inputs.private.sqlite').write_bytes(b'corrupt')
  with self.assertRaises(AssertionError):publication_checkpoint(self.root,state)
 def test_invalid_publication_counts_prevent_retirement(self):
  state=self.ready();value=read(self.root/'snapshot'/'validation.json');value['wins']=0;write(self.root/'snapshot'/'validation.json',value)
  with self.assertRaises(AssertionError):publication_checkpoint(self.root,state,create=True)
  self.assertTrue((self.root/'screen'/'result.sqlite').exists())
 def test_changed_submission_identity_is_rejected(self):
  folder,record=self.stage();retire_verified_transport(folder,record)
  with self.assertRaises(AssertionError):local_result_status(folder,{**record,'sha256':'other-job'})

 def selected(self):
  state=self.ready();full=self.root/'full'
  (full/'-input.sqlite').write_bytes(b'frozen input')
  manifest=read(full/'manifest.json');manifest['sqliteSha256']=digest(full/'-input.sqlite');write(full/'manifest.json',manifest)
  write(full/'schedule-verification.json',{'races':10_000_000,'allGeneratedTriplesDistinctPlayers':True,
   'playerQuotasVerified':True,'withinPlayerIdeaQuotasVerified':True,'foreignKeysValid':True,'sqliteIntegrity':'ok'})
  write(full/'selection.json',{'selected':[1,2,3]})
  state['jobs']={}
  return state

 def test_full_schedule_checkpoint_retires_screening_before_full_download_and_survives_restart(self):
  state=self.selected();full=self.root/'full'
  (self.root/'captures').mkdir();(self.root/'captures'/'one.json').write_text('{}')
  selection_checkpoint(self.root,state,create=True)
  self.assertGreater(retire_selected_screening(self.root,state),0)
  self.assertFalse((self.root/'screen'/'result.sqlite').exists())
  self.assertFalse((self.root/'captures'/'one.json').exists())
  self.assertTrue((full/'-input.sqlite').exists())
  self.assertTrue((self.root/'screen'/'team-catalog.private.sqlite').exists())
  self.assertEqual(retire_selected_screening(self.root,state),0)
  tree=ast.parse((pathlib.Path(__file__).resolve().parent.parent/'pipeline.py').read_text())
  function=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='prepare_full_stage')
  env={'selection_checkpoint':selection_checkpoint,'retire_selected_screening':retire_selected_screening,'read':read}
  exec(compile(ast.Module(body=[function],type_ignores=[]),'pipeline.py','exec'),env)
  # No generators, probes, submissions, or screen collect() are available here.
  screen,status,returned=env['prepare_full_stage'](None,self.root,state)
  self.assertEqual(returned,full);self.assertEqual(status['state'],'done')
  (full/'selection.json').write_text('{}')
  with self.assertRaisesRegex(AssertionError,'checkpoint changed'):selection_checkpoint(self.root,state)

 def test_unverified_or_changed_full_schedule_cannot_retire_screening(self):
  state=self.selected();full=self.root/'full'
  (full/'-input.sqlite').write_text('tampered')
  with self.assertRaises(AssertionError):selection_checkpoint(self.root,state,create=True)
  self.assertTrue((self.root/'screen'/'result.sqlite').exists())

 def test_decompression_pauses_before_consuming_reserve_and_resumes_from_same_download(self):
  tree=ast.parse((pathlib.Path(__file__).resolve().parent.parent/'pipeline.py').read_text())
  functions=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in ('require_disk_space','extract_result')]
  usage=types.SimpleNamespace(disk_usage=lambda folder:types.SimpleNamespace(free=100))
  env={'shutil':usage,'gzip':gzip};exec(compile(ast.Module(body=functions,type_ignores=[]),'pipeline.py','exec'),env)
  compressed=self.root/'result.sqlite.gz';result=self.root/'result.sqlite'
  payload=b'completed remote results';compressed.write_bytes(gzip.compress(payload))
  with self.assertRaisesRegex(RuntimeError,'existing results retained'):env['extract_result'](compressed,result,1)
  self.assertTrue(compressed.exists());self.assertFalse(result.exists())
  usage.disk_usage=lambda folder:types.SimpleNamespace(free=2*1024**3)
  env['extract_result'](compressed,result,1)
  self.assertEqual(result.read_bytes(),payload)

 def test_verified_collection_resumes_without_submission_or_redownload(self):
  tree=ast.parse((pathlib.Path(__file__).resolve().parent.parent/'pipeline.py').read_text())
  function=next(node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name=='collect')
  env={'local_result_status':lambda root,record:{'state':'done'}}
  exec(compile(ast.Module(body=[function],type_ignores=[]),'pipeline.py','exec'),env)
  self.assertEqual(env['collect'](None,{'jobs':{'full':{'committed':True}}},'full',self.root),{'state':'done'})

 def test_publication_checkpoint_skips_all_generators_and_remote_collection(self):
  tree=ast.parse((pathlib.Path(__file__).resolve().parent.parent/'pipeline.py').read_text())
  function=next(node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name=='process')
  root=self.root/'runs'/'2026-10-25';root.mkdir(parents=True)
  (root/'publication-checkpoint.json').write_text('{}')
  state={'phase':'skill-assets-ready','eventConfig':{},'generatorSha256s':{},'resourceDir':'unused','resourceSha256':'same'}
  calls=[]
  def publish(*args):calls.append('publish');state['published']=True;return {}
  env={'freeze':lambda *args:state,'STATE_ROOT':self.root,'safe_workspace':lambda path:path,'CONFIG':{},
   'os':types.SimpleNamespace(environ={}), 'digest':lambda path:'same','verify_resource_bundle':lambda *args:True,'publication_checkpoint':lambda *args:True,
   'retire_consumed_screening':lambda *args:calls.append('retire'),'publish':publish,'read':lambda path:{},
   'persist_selection':lambda *args:calls.append('selection'),'retain_full_input':lambda *args:None,
   'cleanup_remote':lambda *args:calls.append('remote-cleanup'),'cleanup_generated':lambda *args:None,
   'save':lambda *args:None,'json':json}
  exec(compile(ast.Module(body=[function],type_ignores=[]),'pipeline.py','exec'),env)
  env['process'](None,'2026-10-25')
  self.assertEqual(calls,['retire','publish','selection','remote-cleanup'])
  self.assertEqual(state['phase'],'complete')
  state.update(phase='skill-assets-ready',published=False);calls.clear()
  env['process'](None,'2026-10-25',prepare_only=True)
  self.assertEqual(calls,[])
  self.assertEqual(state['phase'],'skill-assets-ready')

 def test_checkpoints_follow_frozen_30m_budget_and_reject_mismatches(self):
  full,record=self.stage('full',races=30_000_000);screen,_=self.stage('screen',races=3_000_000)
  (full/'-input.sqlite').write_bytes(b'frozen 30m input')
  manifest=read(full/'manifest.json');manifest['sqliteSha256']=digest(full/'-input.sqlite');write(full/'manifest.json',manifest)
  write(full/'schedule-verification.json',{'races':30_000_000,'allGeneratedTriplesDistinctPlayers':True,
   'playerQuotasVerified':True,'withinPlayerIdeaQuotasVerified':True,'foreignKeysValid':True,'sqliteIntegrity':'ok'})
  write(full/'selection.json',{'selected':[1,2,3]})
  output=self.root/'snapshot';output.mkdir()
  write(output/'validation.json',{'races':30_000_000,'wins':30_000_000,'runnerExposures':270_000_000,'skillAnalysis':{'complete':True}})
  write(output/'archive.json',{'snapshotId':'cm23-2026-12-06'})
  (output/'snapshot-inputs.private.sqlite').write_bytes(b'lobby-inputs')
  state={'date':'2026-12-06','campaign':'cm23','nonce':'unique','screenFolder':'screen','fullBudget':30_000_000,'jobs':{}}
  selection_checkpoint(self.root,state,create=True)
  state['jobs']={'full':record}
  publication_checkpoint(self.root,state,create=True)
  (self.root/'publication-checkpoint.json').unlink()
  bad_validation=read(output/'validation.json');bad_validation['runnerExposures']=90_000_000;write(output/'validation.json',bad_validation)
  with self.assertRaises(AssertionError):publication_checkpoint(self.root,state,create=True)
  (self.root/'selection-checkpoint.json').unlink()
  state['fullBudget']=25_000_000
  with self.assertRaises(AssertionError):selection_checkpoint(self.root,state,create=True)

if __name__=='__main__':unittest.main()
