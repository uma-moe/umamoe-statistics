import gc,gzip,hashlib,json,pathlib,sqlite3,sys,tempfile,types,unittest
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parent.parent))
import competitive_reviews as review
from engine_provenance import check_engine_compatibility
from artifact_lifecycle import retire_verified_transport

class CompetitiveReviewTests(unittest.TestCase):
 def test_missing_input_is_not_created(self):
  with tempfile.TemporaryDirectory() as tmp:
   screen=pathlib.Path(tmp)
   (screen/'submission.json').write_text(json.dumps({'localFilename':'missing.sqlite.gz'}))
   with self.assertRaises(sqlite3.OperationalError):review.input_teams(screen)
   self.assertFalse((screen/'missing.sqlite').exists())

 def test_retired_input_requires_a_verified_result(self):
  with tempfile.TemporaryDirectory() as tmp:
   screen=pathlib.Path(tmp)
   (screen/'submission.json').write_text(json.dumps({'localFilename':'missing.sqlite.gz'}))
   (screen/'input-cleanup.json').write_text('{}')
   with self.assertRaisesRegex(AssertionError,'no verified result'):review.input_teams(screen)
   self.assertFalse((screen/'result.sqlite').exists())

 def test_shortlist_budget_shared_reference_and_no_retirement(self):
  values=[{'candidateId':i,'referenceId':ref,'signature':str(i),'ownerIndex':ref,'n':500,'rate':.8+gain,
   'gain':gain,'candidateOnlyWins':int(100+500*gain),'referenceOnlyWins':100}
   for i,ref,gain in [(1,10,.04),(2,10,.03),(3,20,.02),(4,20,-.10)]]
  chosen,cost=review.shortlist(values,budget=3000)
  self.assertEqual([v['candidateId'] for v in chosen],[1,2]);self.assertEqual(cost,3000)
  self.assertEqual(values[-1]['gain'],-.10)

 def test_streamed_continuation_merge_and_retries(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=pathlib.Path(tmp);screen=root/'screen';screen.mkdir()
   read=lambda path:json.loads(path.read_text())
   def write(path,value):path.parent.mkdir(exist_ok=True,parents=True);path.write_text(json.dumps(value))
   digest=lambda path:hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()
   p=types.SimpleNamespace(read=read,write=write,digest=digest,cleanup_generated=lambda folder:None,
    remote_name=lambda state,stage:'-fixture-'+stage+'.sqlite.gz',identity=lambda status:status['binary']+status['resources'],TerminalFailure=RuntimeError,
    check_engine_compatibility=check_engine_compatibility)
   side=sqlite3.connect(screen/'team-catalog.private.sqlite')
   side.executescript('CREATE TABLE players(owner_index INTEGER,viewer_id TEXT);CREATE TABLE teams(id INTEGER PRIMARY KEY,owner_index INTEGER,signature TEXT,focal_races INTEGER,total_appearances INTEGER);CREATE TABLE paused_reviews(team_id INTEGER,reference_team_id INTEGER);')
   side.executemany('INSERT INTO players VALUES(?,?)',[(0,'a'),(1,'b'),(2,'c')])
   side.executemany('INSERT INTO teams VALUES(?,?,?,?,?)',[(tid,0 if tid<5 else tid-4,str(tid),500 if tid<4 else 10 if tid==4 else 0,0) for tid in range(7)])
   side.executemany('INSERT INTO paused_reviews VALUES(?,0)',[(1,),(2,),(3,)]);side.commit();side.close()
   sql=sqlite3.connect(screen/'input.sqlite')
   sql.executescript('CREATE TABLE teams(id INTEGER PRIMARY KEY,runners_json TEXT,owner_index INTEGER,idea_key TEXT,signature TEXT);CREATE TABLE matchups(id INTEGER PRIMARY KEY,team0 INTEGER,team1 INTEGER,team2 INTEGER,seed INTEGER,course_id INTEGER,setup_json TEXT,gates BLOB,focal_team INTEGER,focal_slot INTEGER,context_id INTEGER);')
   sql.executemany('INSERT INTO teams VALUES(?,?,?,?,?)',[(tid,'[]',0 if tid<5 else tid-4,str(tid),str(tid)) for tid in range(7)])
   race=0
   for ctx in range(500):
    for tid in range(4):sql.execute('INSERT INTO matchups VALUES(?,?,?,?,?,?,?,?,?,?,?)',(race,tid,5,6,ctx,10506,'{}',bytes(range(1,10)),tid,0,ctx));race+=1
   for ctx in range(500,510):sql.execute('INSERT INTO matchups VALUES(?,?,?,?,?,?,?,?,?,?,?)',(race,4,5,6,ctx,10506,'{}',bytes(range(1,10)),4,0,ctx));race+=1
   sql.commit()
   with sqlite3.connect(screen/'result.sqlite') as result:sql.backup(result)
   sql.close()
   with sqlite3.connect(screen/'result.sqlite') as result:
    result.execute('ALTER TABLE matchups ADD COLUMN finishing_order BLOB')
    for tid,limit in [(0,250),(1,350),(2,300),(3,0),(4,510)]:
     result.execute('UPDATE matchups SET finishing_order=? WHERE focal_team=? AND context_id<?',(bytes(range(9)),tid,limit))
     result.execute('UPDATE matchups SET finishing_order=? WHERE focal_team=? AND context_id>=?',(bytes([3,4,5,6,7,8,0,1,2]),tid,limit))
   record={'localFilename':'input.sqlite.gz','sha256':'12345678'+'a'*56,'races':race}
   write(screen/'submission.json',record)
   status={'state':'done','binary':'engine','resources':'resource','result_sha256':'first-result','input_sha256':record['sha256'],'races_completed':race}
   write(screen/'remote-status.json',status)
   write(screen/'input-verification.json',{'allInputRowsUnchanged':True,'races':race})
   write(screen/'manifest.json',{'races':race,'pausedReview':{'races':2000,'policy':'competitive-v1'},'setup':{},'courseId':10701,'calibrationOnly':False})
   write(root/'priors.json',{'owners':[{'viewerId':'a','selectedSignatures':['0']},{'viewerId':'b','selectedSignatures':['5']},{'viewerId':'c','selectedSignatures':['6']}]})
   original_teams=review.input_teams(screen)
   retire_verified_transport(screen,record)
   self.assertFalse((screen/'input.sqlite').exists())
   # Reproduce the empty file left by the old writable SQLite connection.
   (screen/'input.sqlite').touch()
   self.assertEqual(review.input_teams(screen),original_teams)
   folder=review.prepare(p,root,{},screen,continuation_budget=4000)
   plan=read(folder/'manifest.json')
   self.assertEqual((plan['reviewRaces'],plan['ordinaryRaces'],plan['races']),(3000,1000,4000))
   self.assertEqual(set(plan['continuedCandidates']),{1,2})
   input_path=folder/'-fixture-screen-continuation.sqlite'
   with sqlite3.connect(input_path) as inp,sqlite3.connect(folder/'result.sqlite') as result:inp.backup(result)
   with sqlite3.connect(folder/'result.sqlite') as result:
    self.assertEqual(result.execute('SELECT DISTINCT course_id FROM matchups').fetchall(),[(10701,)])
    result.execute('ALTER TABLE matchups ADD COLUMN finishing_order BLOB');result.execute('UPDATE matchups SET finishing_order=?',(bytes(range(9)),))
    self.assertEqual(result.execute('SELECT count(*) FROM matchups WHERE focal_team=3').fetchone()[0],0)
   write(folder/'input-verification.json',{'allInputRowsUnchanged':True,'races':4000})
   second={**status,'binary':'new-engine','resources':'updated-resource','result_sha256':'second-result','races_completed':4000}
   combined,combined_status=review.merge(p,root,screen,folder,status,second)
   with sqlite3.connect(combined/'team-catalog.private.sqlite') as side:
    self.assertEqual(dict(side.execute('SELECT id,focal_races FROM teams')),{0:1500,1:1500,2:1500,3:500,4:1010,5:0,6:0})
   with sqlite3.connect(combined/'result.sqlite') as result:
    self.assertEqual(result.execute('SELECT count(*) FROM matchups').fetchone()[0],6010)
    self.assertEqual(result.execute('SELECT count(distinct context_id) FROM matchups').fetchone()[0],1510)
   self.assertEqual(combined_status['races_completed'],6010)
   self.assertEqual([s['resources'] for s in combined_status['engineComponents']],['resource','updated-resource'])
   self.assertFalse(read(root/'engine-changes.json')[0]['blocking'])
   self.assertEqual([s['binary'] for s in combined_status['engineComponents']],['engine','new-engine'])
   self.assertEqual(review.merge(p,root,screen,folder,status,second)[0],combined)
   with self.assertRaises(AssertionError):review.merge(p,root,screen,folder,status,{**second,'result_sha256':'changed'})
   (combined/'manifest.json').unlink()
   with self.assertRaisesRegex(RuntimeError,'Missing simulator'):review.merge(p,root,screen,folder,status,{**second,'binary':''})
   # SQLite transaction contexts do not close handles; Windows cannot remove
   # fixture files until both named and cyclically referenced handles close.
   for connection in (side,inp,result):connection.close()
   gc.collect()

if __name__=='__main__':unittest.main()
