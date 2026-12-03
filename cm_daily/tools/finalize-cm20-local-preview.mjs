import assert from 'node:assert/strict';
import { createWriteStream,readFileSync,renameSync,rmSync,writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { finished } from 'node:stream/promises';
import { createGzip,gunzipSync } from 'node:zlib';
const root=process.env.CM20_OUTPUT_ROOT??'tmp/cm20-local-preview';
const manifest=JSON.parse(readFileSync(join(root,'manifest.json')));
const snapshot=manifest.snapshots[0];
const folder=join(root,'data',snapshot.snapshotId);
const index=JSON.parse(gunzipSync(readFileSync(join(folder,'performers.json.gz'))));
if(index.format===3) {
    const target=join(folder,'performers.json.gz');
    const partial=target+'.partial';
    rmSync(partial,{force:true});
    const output=createWriteStream(partial,{flags:'wx'});
    const gzip=createGzip();
    gzip.on('error',error=>output.destroy(error));
    gzip.pipe(output);
    const write=async value=>{if(!gzip.write(value))await new Promise(resolve=>gzip.once('drain',resolve));};
    let currentShard=-1,shardTeams;
    try {
      await write(`{"snapshotId":${JSON.stringify(snapshot.snapshotId)},"teams":[`);
      for(let i=0;i<index.teamIds.length;i++) {
        const id=index.teamIds[i];
        const shard=Math.floor(i/256);
        if(shard!==currentShard) {
          shardTeams=JSON.parse(gunzipSync(readFileSync(join(folder,'teams',`${shard}.json.gz`)))).teams;
          currentShard=shard;
        }
        const t=shardTeams[id];
        assert.ok(t); assert.equal(t.n,index.teams[i][4]);
        const team={...t,archiveIndex:i,members:t.members.map(({id,card,chara,style,racingStyle,score})=>({id,card,chara,style,racingStyle,score}))};
        await write((i?',':'')+JSON.stringify(team));
      }
      const complete=finished(output);
      gzip.end(']}\n');
      await complete;
      renameSync(partial,target);
    } catch(error) {
      gzip.destroy();output.destroy();rmSync(partial,{force:true});throw error;
    }
}
// Remote status identifies versions/resources but does not provide a binary SHA-256.
// Keep that limitation explicit rather than labeling a hash of path strings as a binary hash.
if(snapshot.engineSha256) {
    snapshot.engineIdentitySha256=snapshot.engineSha256;
    snapshot.engineSha256='';
    const status=JSON.parse(readFileSync(join(process.env.CM20_RESULT_ROOT??'tmp/cm20-publication-10m-20260916','remote-status.json')));
    snapshot.engineProvenance={binary:status.binary,resources:status.resources};
    writeFileSync(join(root,'manifest.json'),JSON.stringify(manifest,null,2)+'\n');
    writeFileSync(join(folder,'snapshot.json'),JSON.stringify(snapshot)+'\n');
}
console.log(`Finalized ${snapshot.snapshotId}: consistent block-based team intervals and honest engine provenance`);
