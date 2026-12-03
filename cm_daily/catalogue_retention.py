"""Archive and retire inactive daily catalogues; preserve published datasets and priors."""
import argparse,contextlib,datetime as dt,gzip,hashlib,json,os,pathlib,re,tempfile
from psycopg2.extras import Json

TABLES=('simulation_builds','simulation_teams','simulation_aggregate_payloads')
DAILY=re.compile(r'^cm\d+-\d{4}-\d{2}-\d{2}$')

def retirement_plan(headers):
 """Keep every enabled dataset, experiments and the newest disabled rollback per CM."""
 keep={row['snapshot_id'] for row in headers if row['enabled']}
 current={}
 for sid in keep:
  if DAILY.fullmatch(sid):current[sid.split('-')[0]]=max(current.get(sid.split('-')[0],''),sid)
 for campaign,active in current.items():
  older=[row['snapshot_id'] for row in headers if DAILY.fullmatch(row['snapshot_id'])
   and row['snapshot_id'].startswith(campaign+'-') and row['snapshot_id']<active]
  if older:keep.add(max(older))
 targets=sorted(row['snapshot_id'] for row in headers if DAILY.fullmatch(row['snapshot_id'])
  and not row['enabled'] and not row['public_metadata'].get('catalogueRetired')
  and row['snapshot_id'] not in keep and row['snapshot_id'].split('-')[0] in current
  and row['snapshot_id']<current[row['snapshot_id'].split('-')[0]])
 return {'keep':sorted(keep),'retire':targets}

def sha(path):
 with pathlib.Path(path).open('rb') as stream:return hashlib.file_digest(stream,'sha256').hexdigest()

def verify_rows(path,sid):
 rows=0
 with gzip.open(path,'rt',encoding='utf-8') as stream:
  for line in stream:
   assert json.loads(line)['snapshot_id']==sid,'Archive contains another snapshot'
   rows+=1
 return rows

def verify_object(client,bucket,key,expected):
 response=client.get_object(Bucket=bucket,Key=key);digest=hashlib.sha256()
 try:
  while chunk:=response['Body'].read(4*1024*1024):digest.update(chunk)
 finally:response['Body'].close()
 assert digest.hexdigest()==expected,'Stored catalogue archive checksum mismatch'

def backup_table(db,client,bucket,sid,table,folder):
 assert table in TABLES
 path=folder/(table+'.jsonl.gz');rows=0
 with path.open('wb') as out,gzip.GzipFile(filename='',fileobj=out,mode='wb',compresslevel=1,mtime=0) as compressed:
  with db.cursor(name='retire_'+table) as stream:
   stream.itersize=200
   stream.execute(f'SELECT row_to_json(t)::text FROM cm_analytics.{table} t WHERE snapshot_id=%s',(sid,))
   while batch:=stream.fetchmany(200):
    for (line,) in batch:compressed.write((line+'\n').encode('utf-8'));rows+=1
 assert verify_rows(path,sid)==rows
 if rows:
  with gzip.open(path,'rt',encoding='utf-8') as source:sample=source.readline()
  with db.cursor() as cursor:
   cursor.execute(f'SELECT row_to_json(r)::jsonb=%s::jsonb FROM json_populate_record(NULL::cm_analytics.{table},%s::json) r',(sample,sample))
   assert cursor.fetchone()[0],'Archive does not round-trip through the source PostgreSQL row type'
 checksum=sha(path);key=f'simdata-private-retired-catalogues/{sid}/v1/{table}.{checksum[:16]}.jsonl.gz'
 client.upload_file(str(path),bucket,key,ExtraArgs={'ContentType':'application/gzip','Metadata':{'sha256':checksum}})
 verify_object(client,bucket,key,checksum)
 return {'key':key,'sha256':checksum,'rows':rows,'bytes':path.stat().st_size}

def retire_catalogues(db,apply=False,audit_root=None):
 audit_root=pathlib.Path(audit_root or pathlib.Path(os.environ.get('CM_STATE_ROOT') or os.environ.get('CM20_STATE_ROOT') or '/var/lib/umamoe-analytics/cm')/'catalogue-retention')
 audit_root.mkdir(parents=True,exist_ok=True)
 with db:
  with db.cursor() as cursor:
   cursor.execute('SELECT snapshot_id,enabled,public_metadata FROM cm_analytics.simulation_snapshots')
   headers=[dict(zip(('snapshot_id','enabled','public_metadata'),row)) for row in cursor.fetchall()]
 plan=retirement_plan(headers);stamp=dt.datetime.now(dt.UTC).strftime('%Y%m%dT%H%M%SZ')
 report={'startedAt':stamp,'apply':apply,'plan':plan,'retired':[],'deferred':[]}
 receipt=audit_root/('retention-'+stamp+'.json')
 receipt.write_text(json.dumps(report)+'\n')
 print(json.dumps({'catalogueRetentionPlan':plan,'apply':apply}),flush=True)
 if not apply or not plan['retire']:return report
 import boto3
 bucket = os.environ.get('R2_PRIVATE_ARCHIVE_BUCKET') or os.environ['R2_BUCKET']
 client=boto3.client('s3',endpoint_url=os.environ['R2_ENDPOINT'],aws_access_key_id=os.environ['R2_ACCESS_KEY_ID'],
  aws_secret_access_key=os.environ['R2_SECRET_ACCESS_KEY'],region_name='auto')
 try:
  for sid in plan['retire']:
   with tempfile.TemporaryDirectory(prefix='archive-',dir=audit_root) as tmp:
    folder=pathlib.Path(tmp)
    with db:
     with db.cursor() as cursor:
      cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
      cursor.execute('SET LOCAL statement_timeout = \'5min\'')
      cursor.execute('SELECT row_to_json(s)::text FROM cm_analytics.simulation_snapshots s WHERE snapshot_id=%s FOR SHARE',(sid,))
      header=cursor.fetchone();assert header
      original=json.loads(header[0]);assert not original['enabled']
      if original['public_metadata'].get('catalogueRetired'):continue
      prefix=f'simdata-private-retired-catalogues/{sid}/v1/'
      header_bytes=(header[0]+'\n').encode('utf-8');header_hash=hashlib.sha256(header_bytes).hexdigest()
      header_key=prefix+'snapshot.'+header_hash[:16]+'.json'
      client.put_object(Bucket=bucket,Key=header_key,Body=header_bytes,ContentType='application/json')
      verify_object(client,bucket,header_key,header_hash)
      tables={table:backup_table(db,client,bucket,sid,table,folder) for table in TABLES}
      proof={'schemaVersion':1,'snapshotId':sid,'verified':True,'manifestKey':prefix+'manifest.json',
       'snapshotHeader':{'key':header_key,'sha256':header_hash},'tables':tables,'archivedAt':dt.datetime.now(dt.UTC).isoformat()}
      body=(json.dumps(proof,separators=(',',':'))+'\n').encode('utf-8')
      client.put_object(Bucket=bucket,Key=proof['manifestKey'],Body=body,ContentType='application/json')
      verify_object(client,bucket,proof['manifestKey'],hashlib.sha256(body).hexdigest())
      cursor.execute('SELECT cm_analytics.retire_daily_snapshot_catalogue(%s,%s)',(sid,Json(proof)))
      deleted=cursor.fetchone()[0]
    report['retired'].append(deleted)
    receipt.write_text(json.dumps(report)+'\n')
    print(json.dumps({'catalogueRetired':deleted,'privateArchive':proof['manifestKey']}),flush=True)
 finally:client.close()
 report['completedAt']=dt.datetime.now(dt.UTC).isoformat();receipt.write_text(json.dumps(report)+'\n')
 return report

if __name__=='__main__':
 parser=argparse.ArgumentParser();parser.add_argument('--apply',action='store_true');args=parser.parse_args()
 import pipeline as p
 with contextlib.closing(p.connect()) as db:retire_catalogues(db,apply=args.apply)
