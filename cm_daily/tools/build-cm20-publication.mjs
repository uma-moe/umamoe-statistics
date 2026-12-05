import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { readFileSync, mkdirSync, writeFileSync, existsSync, createReadStream, createWriteStream } from 'node:fs';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { createGzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import { isDebufferRunner, loadSkills, resourceBundleSha256 } from '../resources.mjs';

const screeningRoot = resolve(process.env.CM20_SCREEN_ROOT ?? 'tmp/cm20-prescreen-20260916');
const output = resolve(process.argv[2] ?? 'tmp/cm20-publication-10m-20260916');
const rawBudget = (process.env.CM_FULL_BUDGET || process.env.CM20_FULL_BUDGET || '30000000').trim();
const budget = Number(rawBudget);
assert.ok(Number.isInteger(budget) && budget > 0, `Invalid CM_FULL_BUDGET/CM20_FULL_BUDGET: ${rawBudget}`);
function formatRacePhrase(races) {
    if (races >= 1_000_000 && races % 100_000 === 0) {
        const millions = races / 1_000_000;
        return `${Number.isInteger(millions) ? millions : millions.toFixed(1)} million`;
    }
    return races.toLocaleString('en-US');
}
const basename=process.env.CM20_JOB_BASENAME ?? '-cm20-publication-10m-20260916-001';
assert.match(basename,/^-[a-z0-9-]+$/);
const screeningManifest = JSON.parse(readFileSync(join(screeningRoot,'manifest.json')));
const courseId = screeningManifest.courseId;
assert.ok(Number.isInteger(courseId) && courseId > 0);
if (process.env.CM_DAILY_COURSE_ID) assert.equal(courseId, Number(process.env.CM_DAILY_COURSE_ID));
if (process.env.CM_DAILY_SETUP) assert.deepEqual(screeningManifest.setup, JSON.parse(process.env.CM_DAILY_SETUP));
const status = JSON.parse(readFileSync(join(screeningRoot,'remote-status.json')));
assert.equal(status.state,'done'); assert.equal(status.races_completed,screeningManifest.races);
const sidecarDb = new DatabaseSync(join(screeningRoot,'team-catalog.private.sqlite'),{readOnly:true});
assert.equal(sidecarDb.prepare('PRAGMA integrity_check').get().integrity_check,'ok');
const sidecar = {
    players:sidecarDb.prepare('SELECT owner_index AS ownerIndex,viewer_id AS viewerId FROM players ORDER BY owner_index').all(),
    reusedOwners:sidecarDb.prepare('SELECT data_json FROM reused_owners ORDER BY owner_index').all().map(r=>JSON.parse(r.data_json)),
    strengthPriors:sidecarDb.prepare('SELECT owner_index AS ownerIndex,viewer_id AS viewerId,data_json FROM strength_priors ORDER BY owner_index').all()
        .map(r=>({ownerIndex:r.ownerIndex,viewerId:r.viewerId,publicationEvidence:JSON.parse(r.data_json)})),
};
const reviewed=new Map(sidecarDb.prepare("SELECT name FROM sqlite_master WHERE name='paused_reviews'").get()
    ?sidecarDb.prepare('SELECT team_id,reference_team_id FROM paused_reviews').all().map(r=>[r.team_id,r.reference_team_id]):[]);
const pairedTeamIds=new Set([...reviewed.keys(),...reviewed.values()]);
const firstSource = sidecarDb.prepare('SELECT metadata_json FROM team_sources WHERE team_id=? ORDER BY source_sequence LIMIT 1');
const newestSource = sidecarDb.prepare('SELECT MAX(collected_at) AS collectedAt FROM team_sources WHERE team_id=?');
const sidecarTeams = new Map();
for(const t of sidecarDb.prepare('SELECT id,owner_index AS ownerIndex,signature,idea_key AS ideaKey,focal_races AS focalRaces,total_appearances AS totalAppearances FROM teams ORDER BY id').iterate()) {
    const source=firstSource.get(t.id);assert.ok(source,`Team ${t.id} has no capture metadata`);
    const sourceMetadata=JSON.parse(source.metadata_json);
    // Deck/parent trees stay in the SQLite sidecar, not the in-memory roster.
    sidecarTeams.set(t.id,{...t,firstSource:{members:sourceMetadata.members.map(m=>({card:m.card,score:m.score}))},newest:newestSource.get(t.id).collectedAt});
}
const skillById = loadSkills();
const skillDataSha256 = resourceBundleSha256();
const hash = x=>createHash('sha256').update(x).digest('hex');
const generatorSeed=process.env.CM20_GENERATOR_SEED?Number(process.env.CM20_GENERATOR_SEED):randomBytes(4).readUInt32LE();
let rng=generatorSeed||1;
function random() { rng^=rng<<13; rng^=rng>>>17; rng^=rng<<5; return (rng>>>0)/4294967296; }
function pick(n) { return Math.floor(random()*n); }
function shuffle(v) { const a=[...v]; for(let i=a.length-1;i>0;i--){ const j=pick(i+1); [a[i],a[j]]=[a[j],a[i]]; } return a; }
const sourceDb = new DatabaseSync(join(screeningRoot,'result.sqlite'),{readOnly:true});
const originalDb = new DatabaseSync(join(screeningRoot,(JSON.parse(readFileSync(join(screeningRoot,'submission.json'))).localFilename??'-cm20-prescreen-20260916-001.sqlite.gz').replace(/\.gz$/,'')),{readOnly:true});
assert.equal(sourceDb.prepare('PRAGMA integrity_check').get().integrity_check,'ok');
const inputTeams = originalDb.prepare('SELECT * FROM teams ORDER BY id').all();
const resultTeams = sourceDb.prepare('SELECT * FROM teams ORDER BY id').all();
assert.deepEqual(resultTeams,inputTeams,'Returned team inputs changed');
originalDb.close();
const teams = resultTeams.map(t=>{
    const metadata=sidecarTeams.get(t.id);assert.ok(metadata,`Missing private metadata for team ${t.id}`);
    assert.equal(metadata.ownerIndex,t.owner_index,`Owner mismatch for team ${t.id}`);
    assert.equal(metadata.signature,t.signature,`Signature mismatch for team ${t.id}`);
    return { ...t, runners:JSON.parse(t.runners_json), metadata,
        n:0,wins:0,memberWins:[0,0,0],outcomes:new Map() };
});
const teamById = new Map(teams.map(t=>[t.id,t]));
const byOwner = new Map();
for(const t of teams) { if(!byOwner.has(t.owner_index))byOwner.set(t.owner_index,[]); byOwner.get(t.owner_index).push(t); }
let rows=0, previousContext=-1;
const slotsByContext=new Map();
for(const row of sourceDb.prepare('SELECT id,team0,team1,team2,focal_team,focal_slot,context_id,seed,gates,finishing_order FROM matchups ORDER BY id').iterate()) {
    assert.equal(row.id,rows++);
    assert.equal(row.finishing_order?.length,9,'Missing finish order');
    let mask=0;
    for(const index of row.finishing_order) { assert.ok(index>=0 && index<9); mask|=1<<index; }
    assert.equal(mask,511,'Invalid finish order permutation');
    const slots=[row.team0,row.team1,row.team2];
    assert.equal(slots[row.focal_slot],row.focal_team);
    const t=teamById.get(row.focal_team);
    assert.equal(new Set(slots.map(id=>teamById.get(id).owner_index)).size,3);
    const win=Number(Math.floor(row.finishing_order[0]/3)===row.focal_slot);
    t.n++; t.wins+=win;
    if(win)t.memberWins[row.finishing_order[0]%3]++;
    if(process.env.CM20_FULL_RUN_FIRST!=='1'||pairedTeamIds.has(t.id)) {
        assert.ok(!t.outcomes.has(row.context_id)); t.outcomes.set(row.context_id,win);
    }
    if(row.context_id!==previousContext) { slotsByContext.clear(); previousContext=row.context_id; }
    const comparison={owner:t.owner_index,seed:row.seed,slot:row.focal_slot,gates:Buffer.from(row.gates).toString('hex'),
        opponents:slots.filter((_,i)=>i!==row.focal_slot).join(',')};
    if(slotsByContext.has('context'))assert.deepEqual(comparison,slotsByContext.get('context'));
    else slotsByContext.set('context',comparison);
}
assert.equal(rows,screeningManifest.races);
for(const t of teams)assert.equal(t.n,t.metadata.focalRaces);
sourceDb.close();

// Frozen classifier already used in the CM19 dataset. It never changes simulation inputs.
function isDebuffer(r,score) {
    return isDebufferRunner(r, score, skillById);
}
const effectiveStyleName=r=>r.running_style==='Nige'&&r.skills.some(s=>s.skill_id===202051)?'Oonige':r.running_style;
const styleCode={Nige:1,Senko:2,Sashi:3,Oikomi:4,Oonige:5};
for(const t of teams) {
    const metadata=t.metadata.firstSource.members;
    t.roles=t.runners.map((r,i)=>isDebuffer(r,metadata[i].score)?'debuffer':'carry');
    // Carry identity/style is preserved. Supporting debuffers may change card/build within the same idea.
    t.publicationIdea=JSON.stringify(t.runners.map((r,i)=>t.roles[i]==='debuffer'?['debuffer',effectiveStyleName(r)]:['carry',metadata[i].card,effectiveStyleName(r)])
        .sort((a,b)=>JSON.stringify(a).localeCompare(JSON.stringify(b))));
    t.archetypeKey=t.runners.map((r,i)=>t.roles[i]==='debuffer'?6:styleCode[effectiveStyleName(r)]).sort((a,b)=>a-b).join('-');
    t.newest=t.metadata.newest;
    t.rate=t.n?t.wins/t.n:0;
}
// Inverse normal CDF (Acklam approximation), used for conservative simultaneous paired intervals.
function normalQuantile(p) {
    const a=[-39.6968302866538,220.946098424521,-275.928510446969,138.357751867269,-30.6647980661472,2.50662827745924];
    const b=[-54.4760987982241,161.585836858041,-155.698979859887,66.8013118877197,-13.2806815528857];
    const c=[-0.00778489400243029,-0.322396458041136,-2.40075827716184,-2.54973253934373,4.37466414146497,2.93816398269878];
    const d=[0.00778469570904146,0.32246712907004,2.445134137143,3.75440866190742];
    if(p<0.02425){const q=Math.sqrt(-2*Math.log(p));return (((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5])/((((d[0]*q+d[1])*q+d[2])*q+d[3])*q+1);}
    if(p>1-0.02425)return -normalQuantile(1-p);
    const q=p-.5,r=q*q;return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r+a[5])*q/(((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r+1);
}
function wilson(w,n,z=1.95996398454) {
    const p=w/n,z2=z*z,den=1+z2/n,center=(p+z2/(2*n))/den;
    const half=z*Math.sqrt(p*(1-p)/n+z2/(4*n*n))/den;
    return [Math.max(0,center-half),Math.min(1,center+half)];
}
const comparisonCache=new Map();
function paired(a,b) {
    const key=`${a.id}:${b.id}`;
    if(comparisonCache.has(key))return comparisonCache.get(key);
    assert.equal(a.owner_index,b.owner_index);
    let n=0,aOnly=0,bOnly=0;
    for(const [context,av] of a.outcomes)if(b.outcomes.has(context)) { const bv=b.outcomes.get(context); n++; if(av>bv)aOnly++; if(bv>av)bOnly++; }
    assert.ok(n>0);
    // Bonferroni within each player's full pair family; two discordance proportions per pair.
    // Wilson difference bounds retain uncertainty even when no discordances were observed.
    const k=byOwner.get(a.owner_index).length;
    const comparisons=Math.max(1,k*(k-1)/2);
    const z=normalQuantile(1-.05/(4*comparisons));
    const aci=wilson(aOnly,n,z),bci=wilson(bOnly,n,z);
    const value={reference:a.id,candidate:b.id,n,referenceOnlyWins:aOnly,candidateOnlyWins:bOnly,
        difference:(aOnly-bOnly)/n,ci:[aci[0]-bci[1],aci[1]-bci[0]],alpha:.05,comparisons};
    comparisonCache.set(key,value);return value;
}
const decisions=[];
const selected=[];
const reviewDecisions=[];
const admitted=new Set();
const competitiveReviews=screeningManifest.pausedReview?.policy==='competitive-v1';
const continuedIds=new Set(screeningManifest.pausedReview?.continuedCandidates??[]);
const competitiveByOwner=new Map();
for(const [candidateId,referenceId] of reviewed) {
    const candidate=teamById.get(candidateId),reference=teamById.get(referenceId);
    const expectedN=competitiveReviews&&continuedIds.has(candidateId)?1500:500;
    assert.ok(candidate&&reference&&candidate.n===expectedN&&reference.n>=expectedN,'Paused reviews require all matched first-pass/continuation contexts');
    const comparison=paired(reference,candidate);
    assert.equal(comparison.n,expectedN,'Challenger and boundary contexts must match');
    // Admission is deliberately permissive: uncertainty is a reason to test in
    // the full run, never evidence sufficient for permanent retirement.
    const promote=!competitiveReviews&&comparison.ci[0]<=.01;
    if(promote)admitted.add(candidateId);
    const gain=-comparison.difference;
    const discord=(comparison.referenceOnlyWins+comparison.candidateOnlyWins)/comparison.n;
    const admissionScore=gain-1.645*Math.sqrt(Math.max(0,discord-gain*gain)/comparison.n);
    const decision={ownerIndex:candidate.owner_index,signature:candidate.signature,referenceSignature:reference.signature,
        candidateId,referenceId,promoted:promote,n:candidate.n,rate:candidate.rate,referenceRate:reference.rate,comparison,
        ...(competitiveReviews?{policy:'competitive-v1',continued:continuedIds.has(candidateId),admissionScore,
            reason:continuedIds.has(candidateId)?'observed deficit greater than 1pp':'not selected for continuation'}:{})};
    reviewDecisions.push(decision);
    if(competitiveReviews&&continuedIds.has(candidateId)&&gain>=-.01-1e-12) {
        if(!competitiveByOwner.has(candidate.owner_index))competitiveByOwner.set(candidate.owner_index,[]);
        decision.reason='competitive returning-team limit';competitiveByOwner.get(candidate.owner_index).push(decision);
    }
}
for(const ds of competitiveByOwner.values()) {
    ds.sort((a,b)=>b.admissionScore-a.admissionScore||b.rate-a.rate||a.signature.localeCompare(b.signature));
    for(const decision of ds.slice(0,2)) {
        decision.promoted=true;decision.reason='competitive admission';admitted.add(decision.candidateId);
    }
}
const discovery=process.env.CM20_DISCOVERY_SELECTION==='1';
const override=process.env.CM20_SELECTION_OVERRIDE?JSON.parse(readFileSync(process.env.CM20_SELECTION_OVERRIDE)):null;
if(override)assert.equal(override.sourceSha256,screeningManifest.sourceSha256,'Selection capture identity changed');
const reusedByOwner=new Map((sidecar.reusedOwners??[]).map(p=>[p.ownerIndex,p]));
for(const [ownerIndex,owned] of byOwner) {
    if(process.env.CM20_FULL_RUN_FIRST==='1') {
        const retained=owned.filter(t=>!reviewed.has(t.id)||admitted.has(t.id));
        assert.ok(retained.length);
        selected.push(...retained);
        decisions.push({ownerIndex,originalTeams:owned.length,selectedTeamIds:retained.map(t=>t.id),
            ideas:retained.map(t=>({ideaKey:hash(t.publicationIdea),representative:t.id})),
            weightPerTeam:1/retained.length,discardedIdeas:[],fullRunFirst:true});
        continue;
    }
    if(override){
        const ids=override.selectedTeamIds[String(ownerIndex)];assert.ok(Array.isArray(ids)&&ids.length);
        const retained=owned.filter(t=>ids.includes(t.id));assert.equal(retained.length,ids.length);
        assert.equal(new Set(retained.map(t=>t.publicationIdea)).size,retained.length,'One representative per idea');
        selected.push(...retained);
        decisions.push({ownerIndex,originalTeams:owned.length,ideas:retained.map(t=>({ideaKey:hash(t.publicationIdea),representative:t.id})),selectedTeamIds:ids,weightPerIdea:1/ids.length,discardedIdeas:[],adaptive:true});
        continue;
    }
    if(reusedByOwner.has(ownerIndex)) {
        const old=reusedByOwner.get(ownerIndex);
        const retained=owned.filter(t=>old.selectedSignatures.includes(t.signature));
        assert.ok(retained.length>0 && owned.every(t=>t.n===0));
        selected.push(...retained);
        decisions.push({ownerIndex,originalTeams:owned.length,ideas:retained.map(t=>({ideaKey:hash(t.publicationIdea),representative:t.id})),selectedTeamIds:retained.map(t=>t.id),weightPerIdea:1/retained.length,discardedIdeas:[],reusedPrior:true});
        continue;
    }
    const ideas=new Map();for(const t of owned){if(!ideas.has(t.publicationIdea))ideas.set(t.publicationIdea,[]);ideas.get(t.publicationIdea).push(t);}
    const representatives=[];
    const ideaDecisions=[];
    for(const [idea,variants] of ideas) {
        const best=[...variants].sort((a,b)=>b.rate-a.rate||b.newest.localeCompare(a.newest)||a.id-b.id)[0];
        const contenders=discovery?[best]:variants.filter(t=>t.rate>=best.rate-.01-1e-12 && !variants.some(other=>other.id!==t.id&&paired(other,t).ci[0]>.01));
        assert.ok(contenders.length>0);
        const representative=[...contenders].sort((a,b)=>b.newest.localeCompare(a.newest)||b.rate-a.rate||a.id-b.id)[0];
        representatives.push(representative);
        ideaDecisions.push({ideaKey:hash(idea),representative:representative.id,pointEstimateBest:best.id,
            variants:variants.map(t=>t.id),practicalTieCandidates:contenders.map(t=>t.id),
            reason:representative.id===best.id?'highest-screening-rate-or-recency-tie':'newest-within-one-percentage-point-policy-tie',
            comparisonToPointBest:representative.id===best.id?null:paired(best,representative)});
    }
    const retained=discovery?representatives:representatives.filter(t=>!representatives.some(other=>other.id!==t.id&&paired(other,t).ci[0]>.02));
    assert.ok(retained.length>0);
    for(const t of retained)selected.push(t);
    decisions.push({ownerIndex,originalTeams:owned.length,ideas:ideaDecisions,
        selectedTeamIds:retained.map(t=>t.id),weightPerIdea:1/retained.length,
        discardedIdeas:representatives.filter(t=>!retained.includes(t)).map(t=>({teamId:t.id,
            evidence:representatives.filter(other=>other.id!==t.id).map(other=>paired(other,t)).filter(c=>c.ci[0]>.02)}))});
}
const populations=decisions.map(d=>({ownerIndex:d.ownerIndex,teams:shuffle(d.selectedTeamIds.map(id=>teamById.get(id))),cursor:0,quota:0}));
if(process.env.CM20_SELECT_ONLY==='1'){
 mkdirSync(output,{recursive:true});
 writeFileSync(join(output,'discovery-selection.json'),JSON.stringify({sourceSha256:screeningManifest.sourceSha256,players:decisions,teams:teams.map(t=>({id:t.id,ownerIndex:t.owner_index,n:t.n,wins:t.wins,rate:t.rate,signature:t.signature,ideaKey:hash(t.publicationIdea)}))})+'\n');
 console.log(JSON.stringify({discoverySelected:selected.length,players:populations.length,noPublicationSchedule:true}));
 process.exit(0);
}
assert.equal(populations.length,screeningManifest.players);
const fullBlocks=Math.floor(budget/populations.length);
const tailRaces=budget-fullBlocks*populations.length;
const tailBase=Math.floor(tailRaces*3/populations.length),tailExtra=tailRaces*3%populations.length;
const extra=new Set(shuffle(populations.map(p=>p.ownerIndex)).slice(0,tailExtra));
const tailOwners=populations.flatMap(p=>Array(tailBase+Number(extra.has(p.ownerIndex))).fill(p.ownerIndex));
for(const p of populations)p.quota=fullBlocks*3+tailBase+Number(extra.has(p.ownerIndex));
const populationByOwner=new Map(populations.map(p=>[p.ownerIndex,p]));
for(const p of populations) {
    const base=Math.floor(p.quota/p.teams.length),remainder=p.quota%p.teams.length;
    for(let i=0;i<p.teams.length;i++)p.teams[i].plannedQuota=base+Number(i<remainder);
}
assert.ok(selected.every(t=>t.plannedQuota>0),'Every eligible team must receive full-run races; increase the full-run budget');
for(const t of selected)t.plannedAppearances=0;

// Archetype matching uses the same 54-style taxonomy as the frontend:
// sorted triples of Front/Pace/Late/End/Runaway/Debuffer.  Targets follow the
// weighted publication field after removing the focal player's own teams.
// Only compact team × archetype counters are retained; no race list is held.
const archetypeKeys=[...new Set(selected.map(t=>t.archetypeKey))].sort((a,b)=>a.localeCompare(b,undefined,{numeric:true}));
const archetypeByKey=new Map(archetypeKeys.map((key,index)=>[key,index]));
for(const t of selected)t.archetype=archetypeByKey.get(t.archetypeKey);
const totalTeamSlots=budget*3;
const globalArchetypeSlots=new Float64Array(archetypeKeys.length);
for(const p of populations)p.archetypeSlots=new Uint32Array(archetypeKeys.length);
for(const t of selected){globalArchetypeSlots[t.archetype]+=t.plannedQuota;populations[t.owner_index].archetypeSlots[t.archetype]+=t.plannedQuota;}
const opponentArchetypeWeight=(owner,archetype)=>{
    const p=populations[owner],denominator=totalTeamSlots-p.quota;
    assert.ok(denominator>0);
    return (globalArchetypeSlots[archetype]-p.archetypeSlots[archetype])/denominator;
};

// Matchmaking strength is frozen before publication. Exact signatures known
// yesterday use the much larger prior publication sample; new signatures use
// today's prescreen. A rotating prescreen sample of known signatures estimates
// the change in log-odds between yesterday's and today's opponent fields.
const priorEvidence=new Map();
for(const owner of sidecar.strengthPriors??sidecar.reusedOwners??[]) {
    for(const evidence of owner.publicationEvidence??[]) {
        if(Number.isFinite(evidence.rate)&&Number.isFinite(evidence.n)&&evidence.n>0)priorEvidence.set(evidence.signature,evidence);
    }
}
const clampProbability=value=>Math.max(1e-6,Math.min(1-1e-6,value));
const logit=value=>Math.log(clampProbability(value)/(1-clampProbability(value)));
const logistic=value=>1/(1+Math.exp(-value));
const smooth=(wins,n)=>(wins+20/3)/(n+20);
const anchors=[];
for(const t of selected) {
    const prior=priorEvidence.get(t.signature);
    if(prior&&t.n>0)anchors.push({offset:logit(smooth(t.wins,t.n))-logit(smooth(prior.rate*prior.n,prior.n)),weight:Math.min(t.n,prior.n,500)});
}
const calibrationWeight=anchors.reduce((n,a)=>n+a.weight,0);
const calibrationOffset=calibrationWeight?Math.max(-1,Math.min(1,anchors.reduce((n,a)=>n+a.offset*a.weight,0)/calibrationWeight)):0;
const strengthSources={prior:0,prescreen:0,fallback:0};
for(const t of selected) {
    const prior=priorEvidence.get(t.signature);
    if(prior) { t.matchmakingStrength=logistic(logit(smooth(prior.rate*prior.n,prior.n))+calibrationOffset);t.strengthSource='prior'; }
    else if(t.n>0) { t.matchmakingStrength=smooth(t.wins,t.n);t.strengthSource='prescreen'; }
    else { t.matchmakingStrength=1/3;t.strengthSource='fallback'; }
    strengthSources[t.strengthSource]++;
}

// Weighted bands contain equal shares of the actual 30m publication slots, not
// equal raw team counts. Small fixture populations deliberately use fewer bands
// so that every band has several owners available for the distinct-owner rule.
const requestedStrengthBands=Number(process.env.CM20_MATCHMAKING_BANDS??10);
assert.ok(Number.isInteger(requestedStrengthBands)&&requestedStrengthBands>=1&&requestedStrengthBands<=20);
const strengthBandCount=Math.min(requestedStrengthBands,Math.max(1,Math.floor(populations.length/3)));
let cumulativeSlots=0;
for(const t of [...selected].sort((a,b)=>a.matchmakingStrength-b.matchmakingStrength||a.id-b.id)) {
    t.strengthBand=Math.min(strengthBandCount-1,Math.floor((cumulativeSlots+t.plannedQuota/2)*strengthBandCount/totalTeamSlots));
    cumulativeSlots+=t.plannedQuota;
}
assert.equal(cumulativeSlots,totalTeamSlots);
const strengthBandAppearances=Array(strengthBandCount).fill(0);
for(const t of selected)strengthBandAppearances[t.strengthBand]+=t.plannedQuota;
assert.ok(strengthBandAppearances.every(Boolean));
const strengthBandWeights=strengthBandAppearances.map(n=>n/totalTeamSlots);
const pairCode=Array.from({length:strengthBandCount},()=>Array(strengthBandCount));
const pairMembers=[];
for(let a=0;a<strengthBandCount;a++)for(let b=a;b<strengthBandCount;b++){
    const code=pairMembers.length;pairCode[a][b]=pairCode[b][a]=code;pairMembers.push([a,b]);
}
const pairProbabilities=pairMembers.map(([a,b])=>strengthBandWeights[a]*strengthBandWeights[b]*(a===b?1:2));
assert.ok(Math.abs(pairProbabilities.reduce((a,b)=>a+b,0)-1)<1e-9);
mkdirSync(output,{recursive:true});
const databasePath=join(output,basename+'.sqlite');
assert.ok(!existsSync(databasePath),'Choose a new output directory; refusing to overwrite a prepared submission.');
const db=new DatabaseSync(databasePath);
db.exec(`PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
CREATE TABLE teams(id INTEGER PRIMARY KEY CHECK(id>=0),runners_json TEXT NOT NULL,owner_index INTEGER NOT NULL,idea_key TEXT NOT NULL,signature TEXT NOT NULL);
CREATE TABLE matchups(id INTEGER PRIMARY KEY CHECK(id>=0),team0 INTEGER NOT NULL REFERENCES teams(id),team1 INTEGER NOT NULL REFERENCES teams(id),team2 INTEGER NOT NULL REFERENCES teams(id),seed INTEGER NOT NULL CHECK(seed BETWEEN -2147483648 AND 2147483647),course_id INTEGER NOT NULL,setup_json TEXT NOT NULL,gates BLOB NOT NULL DEFAULT X'010203040506070809' CHECK(length(gates)=9),block_id INTEGER NOT NULL);
CREATE TABLE study_metadata(key TEXT PRIMARY KEY,value_json TEXT NOT NULL);`);
const insertTeam=db.prepare('INSERT INTO teams VALUES(?,?,?,?,?)');
const insertRace=db.prepare('INSERT INTO matchups VALUES(?,?,?,?,?,?,?,?,?)');
db.exec('BEGIN');
for(const t of selected)insertTeam.run(t.id,t.runners_json,t.owner_index,hash(t.publicationIdea),t.signature);
const slotCounts=populations.map(()=>[0,0,0]);
const gateCounts=Array.from({length:9},()=>Array(9).fill(0));
const teamCapacity=teams.length,pairCellCount=pairMembers.length;
const pairExposureCounts=new Uint32Array(teamCapacity*pairCellCount);
const scheduledAppearances=new Uint32Array(teamCapacity);
const archetypeCount=archetypeKeys.length;
const opponentArchetypeCounts=new Uint32Array(teamCapacity*archetypeCount);
const archetypeCompletedAppearances=new Uint32Array(teamCapacity);
const opponentStrengthSums=new Float64Array(teamCapacity);
const opponentStrengthSquares=new Float64Array(teamCapacity);
let raceId=0;
const setupJson=JSON.stringify(screeningManifest.setup);
function legalTriples(owners) {
    const a=shuffle(owners);
    const conflicts=(index,value)=>{const start=index-index%3;return [start,start+1,start+2].some(j=>j!==index&&a[j]===value);};
    for(let start=0;start<a.length;start+=3) {
        while(new Set(a.slice(start,start+3)).size<3) {
            const i=[start,start+1,start+2].find(j=>conflicts(j,a[j]));
            let j,attempts=0;
            do { j=pick(a.length); assert.ok(++attempts<100000); }
            while(Math.floor(j/3)===Math.floor(i/3)||conflicts(i,a[j])||conflicts(j,a[i]));
            [a[i],a[j]]=[a[j],a[i]];
        }
    }
    return a;
}
function nextEntry(owner,slot) {
    const p=populationByOwner.get(owner),team=p.teams[p.cursor++%p.teams.length];
    team.plannedAppearances++;
    assert.ok(team.plannedAppearances<=team.plannedQuota);
    return {owner,team,slot};
}
const archetypeStrengthSlack=Number(process.env.CM20_ARCHETYPE_STRENGTH_SLACK??.5);
assert.ok(Number.isFinite(archetypeStrengthSlack)&&archetypeStrengthSlack>=0&&archetypeStrengthSlack<=1);
function archetypeDeficit(team,opponentArchetype) {
    // Compare with the target after this team's next completed appearance.
    return opponentArchetypeCounts[team.id*archetypeCount+opponentArchetype]
        - 2*(archetypeCompletedAppearances[team.id]+1)*opponentArchetypeWeight(team.owner_index,opponentArchetype);
}
function archetypePlacementScore(entry,knownOpponents) {
    let score=0;
    for(const opponent of knownOpponents) {
        score+=archetypeDeficit(entry.team,opponent.team.archetype);
        score+=archetypeDeficit(opponent.team,entry.team.archetype);
    }
    return score;
}
function chooseEntry(pool,forbiddenOwners,contextCode,knownOpponents) {
    const probability=pairProbabilities[contextCode];
    let candidates=[];
    const window=Math.min(10,pool.length);
    for(let offset=1;offset<=window;offset++) {
        const index=pool.length-offset,entry=pool[index];
        if(forbiddenOwners.has(entry.owner))continue;
        const id=entry.team.id;
        candidates.push({index,strength:pairExposureCounts[id*pairCellCount+contextCode]-scheduledAppearances[id]*probability});
    }
    if(!candidates.length)for(let index=pool.length-1;index>=0;index--){
        const entry=pool[index];if(forbiddenOwners.has(entry.owner))continue;
        const id=entry.team.id;
        candidates.push({index,strength:pairExposureCounts[id*pairCellCount+contextCode]-scheduledAppearances[id]*probability});
    }
    if(!candidates.length)return -1;
    const bestStrength=candidates.reduce((best,v)=>Math.min(best,v.strength),Infinity);
    candidates=candidates.filter(v=>v.strength<=bestStrength+archetypeStrengthSlack+1e-12);
    let best=candidates[0].index,bestArchetype=archetypePlacementScore(pool[best],knownOpponents);
    for(const candidate of candidates.slice(1)) {
        const score=archetypePlacementScore(pool[candidate.index],knownOpponents);
        if(score<bestArchetype-1e-12){best=candidate.index;bestArchetype=score;}
    }
    return best;
}
function assignLanePosition({pool,slot,race,contextCode,assigned,assignedPositions}) {
    const forbidden=new Set();for(let previous=0;previous<slot;previous++)forbidden.add(assigned[previous][race].owner);
    const knownOpponents=Array.from({length:slot},(_,previous)=>assigned[previous][race]);
    const index=chooseEntry(pool,forbidden,contextCode,knownOpponents);
    if(index>=0) {
        const entry=pool[index];pool[index]=pool.at(-1);pool.pop();
        assigned[slot][race]=entry;assignedPositions.push(race);
        const id=entry.team.id;pairExposureCounts[id*pairCellCount+contextCode]++;scheduledAppearances[id]++;
        return;
    }
    // A greedy derangement can leave an illegal final entry in tiny populations.
    // Swap it with an earlier same-band/same-slot assignment. Strength templates,
    // slot balance, and all quotas remain unchanged.
    for(let poolIndex=pool.length-1;poolIndex>=0;poolIndex--){
        const incoming=pool[poolIndex];
        for(let p=assignedPositions.length-1;p>=0;p--){
            const otherRace=assignedPositions[p],outgoing=assigned[slot][otherRace];
            const otherForbidden=new Set();for(let previous=0;previous<slot;previous++)otherForbidden.add(assigned[previous][otherRace].owner);
            if(forbidden.has(outgoing.owner)||otherForbidden.has(incoming.owner))continue;
            const correctedOtherCode=pairCode[laneBandsCurrent[(slot+1)%3][otherRace]][laneBandsCurrent[(slot+2)%3][otherRace]];
            const outgoingId=outgoing.team.id,incomingId=incoming.team.id;
            pairExposureCounts[outgoingId*pairCellCount+correctedOtherCode]--;
            pairExposureCounts[outgoingId*pairCellCount+contextCode]++;
            pairExposureCounts[incomingId*pairCellCount+correctedOtherCode]++;
            scheduledAppearances[incomingId]++;
            assigned[slot][race]=outgoing;assigned[slot][otherRace]=incoming;
            pool[poolIndex]=pool.at(-1);pool.pop();assignedPositions.push(race);
            return;
        }
    }
    assert.fail(`Could not construct a distinct-owner strength-balanced block at race ${race}, slot ${slot}`);
}
let laneBandsCurrent;
function writeBalancedBlock(slotEntries,block) {
    const blockRaces=slotEntries[0].length;
    assert.ok(slotEntries.every(lane=>lane.length===blockRaces));
    const pools=Array.from({length:3},()=>Array.from({length:strengthBandCount},()=>[]));
    for(let slot=0;slot<3;slot++)for(const entry of slotEntries[slot])pools[slot][entry.team.strengthBand].push(entry);
    for(const lanes of pools)for(const pool of lanes){const mixed=shuffle(pool);pool.splice(0,pool.length,...mixed);}
    laneBandsCurrent=slotEntries.map(lane=>shuffle(lane.map(entry=>entry.team.strengthBand)));
    const assigned=Array.from({length:3},()=>Array(blockRaces));
    for(let slot=0;slot<3;slot++){
        const positions=Array.from({length:strengthBandCount},()=>[]);
        for(let race=0;race<blockRaces;race++)positions[laneBandsCurrent[slot][race]].push(race);
        for(let band=0;band<strengthBandCount;band++){
            const assignedPositions=[];
            for(const race of shuffle(positions[band])){
                const opponents=[0,1,2].filter(s=>s!==slot);
                const contextCode=pairCode[laneBandsCurrent[opponents[0]][race]][laneBandsCurrent[opponents[1]][race]];
                assignLanePosition({pool:pools[slot][band],slot,race,contextCode,assigned,assignedPositions});
            }
            assert.equal(pools[slot][band].length,0);
        }
    }
    for(let race=0;race<blockRaces;race++) {
        const entries=[assigned[0][race],assigned[1][race],assigned[2][race]];
        const ids=entries.map(entry=>entry.owner);
        assert.equal(new Set(ids).size,3);
        const trio=entries.map(entry=>entry.team);
        const gates=Buffer.from(shuffle([1,2,3,4,5,6,7,8,9]));
        for(let slot=0;slot<3;slot++)slotCounts[ids[slot]][slot]++;
        for(let r=0;r<9;r++)gateCounts[r][gates[r]-1]++;
        for(let slot=0;slot<3;slot++){
            const id=trio[slot].id,a=trio[(slot+1)%3].matchmakingStrength,b=trio[(slot+2)%3].matchmakingStrength;
            opponentStrengthSums[id]+=a+b;opponentStrengthSquares[id]+=a*a+b*b;
            opponentArchetypeCounts[id*archetypeCount+trio[(slot+1)%3].archetype]++;
            opponentArchetypeCounts[id*archetypeCount+trio[(slot+2)%3].archetype]++;
            archetypeCompletedAppearances[id]++;
        }
        insertRace.run(raceId++,...trio.map(t=>t.id),(random()*4294967296)|0,courseId,setupJson,gates,block);
        if(raceId%1000000===0){db.exec('COMMIT; BEGIN');console.log(`Prepared ${raceId.toLocaleString()} / ${budget.toLocaleString()} publication races`);}
    }
}
for(let block=0;block<fullBlocks;block++){
    const slots=Array.from({length:3},()=>[]);
    for(let slot=0;slot<3;slot++)for(const p of populations)slots[slot].push(nextEntry(p.ownerIndex,slot));
    writeBalancedBlock(slots,block);
}
if(tailRaces){
    const ordered=legalTriples(tailOwners),slots=Array.from({length:3},()=>[]);
    for(let i=0;i<ordered.length;i++)slots[i%3].push(nextEntry(ordered[i],i%3));
    writeBalancedBlock(slots,fullBlocks);
}
assert.equal(raceId,budget);
for(const p of populations) {
    assert.equal(p.cursor,p.quota);
    assert.equal(p.teams.reduce((n,t)=>n+t.plannedAppearances,0),p.quota);
    assert.ok(Math.max(...p.teams.map(t=>t.plannedAppearances))-Math.min(...p.teams.map(t=>t.plannedAppearances))<=1);
    assert.ok(p.teams.every(t=>t.plannedAppearances>0),'Too many retained ideas for the equal-player appearance quota');
}
for(const t of selected){
    assert.equal(t.plannedAppearances,t.plannedQuota);assert.equal(scheduledAppearances[t.id],t.plannedQuota);
    assert.equal(archetypeCompletedAppearances[t.id],t.plannedQuota);
}

function quantile(sorted,p){return sorted[Math.min(sorted.length-1,Math.floor((sorted.length-1)*p))];}
const fairnessRows=[];
for(const t of selected){
    const opponentBands=Array(strengthBandCount).fill(0);let pairTv=0;
    for(let code=0;code<pairCellCount;code++){
        const count=pairExposureCounts[t.id*pairCellCount+code],[a,b]=pairMembers[code];
        opponentBands[a]+=count;opponentBands[b]+=count;
        pairTv+=Math.abs(count/t.plannedQuota-pairProbabilities[code]);
    }
    const bandTv=opponentBands.reduce((sum,count,band)=>sum+Math.abs(count/(2*t.plannedQuota)-strengthBandWeights[band]),0)/2;
    let archetypeTv=0;
    for(let archetype=0;archetype<archetypeCount;archetype++)
        archetypeTv+=Math.abs(opponentArchetypeCounts[t.id*archetypeCount+archetype]/(2*t.plannedQuota)-opponentArchetypeWeight(t.owner_index,archetype));
    archetypeTv/=2;
    const mean=opponentStrengthSums[t.id]/(2*t.plannedQuota);
    const variance=Math.max(0,opponentStrengthSquares[t.id]/(2*t.plannedQuota)-mean*mean);
    fairnessRows.push({teamId:t.id,ownerIndex:t.owner_index,appearances:t.plannedQuota,bandTv,pairTv:pairTv/2,archetypeTv,meanOpponentStrength:mean,opponentStrengthSd:Math.sqrt(variance)});
}
const sortedMetric=key=>fairnessRows.map(row=>row[key]).sort((a,b)=>a-b);
const bandTvs=sortedMetric('bandTv'),pairTvs=sortedMetric('pairTv'),archetypeTvs=sortedMetric('archetypeTv'),meanStrengths=sortedMetric('meanOpponentStrength');
const minTeamQuota=Math.min(...selected.map(t=>t.plannedQuota));
const bandTvLimit=Math.min(1,.05+strengthBandCount/(2*minTeamQuota));
const pairTvLimit=Math.min(1,.12+pairCellCount/(2*minTeamQuota));
const matchmakingAudit={policy:'player-weighted-strength-primary-archetype-secondary-v2',strengthBands:strengthBandCount,pairCells:pairCellCount,
    strengthEvidence:{...strengthSources,calibrationAnchors:anchors.length,calibrationOffsetLogOdds:calibrationOffset},
    bandAppearances:strengthBandAppearances,bandWeights:strengthBandWeights,
    bandTotalVariation:{p50:quantile(bandTvs,.5),p95:quantile(bandTvs,.95),p99:quantile(bandTvs,.99),max:bandTvs.at(-1),p95Limit:bandTvLimit},
    opponentPairTotalVariation:{p50:quantile(pairTvs,.5),p95:quantile(pairTvs,.95),p99:quantile(pairTvs,.99),max:pairTvs.at(-1),p95Limit:pairTvLimit},
    archetypeExposure:{taxonomy:'sorted Front/Pace/Late/End/Runaway/Debuffer triples',objective:'marginal opponent distribution after excluding focal owner; secondary within a bounded strength-deficit shortlist',
        archetypes:archetypeKeys.map((key,index)=>({key,fieldWeight:globalArchetypeSlots[index]/totalTeamSlots})),strengthSlackAppearances:archetypeStrengthSlack,
        totalVariation:{p50:quantile(archetypeTvs,.5),p95:quantile(archetypeTvs,.95),p99:quantile(archetypeTvs,.99),max:archetypeTvs.at(-1)}},
    meanOpponentStrength:{min:meanStrengths[0],p05:quantile(meanStrengths,.05),p50:quantile(meanStrengths,.5),p95:quantile(meanStrengths,.95),max:meanStrengths.at(-1),p95MinusP05:quantile(meanStrengths,.95)-quantile(meanStrengths,.05)},
    worstTeams:[...fairnessRows].sort((a,b)=>b.bandTv-a.bandTv||b.pairTv-a.pairTv||b.archetypeTv-a.archetypeTv).slice(0,20),
    worstArchetypeTeams:[...fairnessRows].sort((a,b)=>b.archetypeTv-a.archetypeTv||b.bandTv-a.bandTv).slice(0,20)};
assert.ok(matchmakingAudit.bandTotalVariation.p95<=bandTvLimit,`Opponent-band fairness p95 ${matchmakingAudit.bandTotalVariation.p95} exceeds ${bandTvLimit}`);
assert.ok(matchmakingAudit.opponentPairTotalVariation.p95<=pairTvLimit,`Opponent-pair fairness p95 ${matchmakingAudit.opponentPairTotalVariation.p95} exceeds ${pairTvLimit}`);
const manifest={schemaVersion:1,stage:'publication',races:budget,players:populations.length,candidateTeams:teams.length,
    pausedReview:{reviewed:reviewDecisions.length,promoted:reviewDecisions.filter(r=>r.promoted).length,
        ...(competitiveReviews?{policy:'competitive-v1',continued:continuedIds.size,maximumReturningTeamsPerPlayer:2,
            admission:'observed deficit <=1pp, rank paired gain minus 1.645 SE; unselected remain paused',
            firstPassReviewRaces:screeningManifest.pausedReview.firstPassRaces,continuationReviewRaces:screeningManifest.pausedReview.continuationRaces}:{})},
    selectedTeams:selected.length,originalExactIdeas:screeningManifest.ideas,
    roleAwareIdeas:new Set(teams.map(t=>`${t.owner_index}:${t.publicationIdea}`)).size,
    discardedVariants:process.env.CM20_FULL_RUN_FIRST==='1'?0:teams.length-decisions.reduce((n,d)=>n+d.ideas.length,0),
    discardedIdeas:decisions.reduce((n,d)=>n+d.discardedIdeas.length,0),
    playersWithMultipleSelectedIdeas:decisions.filter(d=>d.selectedTeamIds.length>1).length,
    playerAppearances:[fullBlocks*3+tailBase,fullBlocks*3+tailBase+Number(tailExtra>0)],playersWithExtraAppearance:tailExtra,
    selectedTeamAppearances:[Math.min(...selected.map(t=>t.plannedAppearances)),Math.max(...selected.map(t=>t.plannedAppearances))],
    matchmaking:matchmakingAudit,
    fullBalancedBlocks:fullBlocks,racesPerFullBlock:populations.length,tailRaces,
    setup:screeningManifest.setup,courseId,motivation:5,generatorSeed,screeningRaces:override?.budgetUsed??rows,reusedPlayers:screeningManifest.reusedPlayers??0,
    screening:{races:rows,sourceSha256:screeningManifest.sourceSha256,resultGzipSha256:status.result_sha256,
        engineBinary:status.binary,resources:status.resources},
    selection:process.env.CM20_FULL_RUN_FIRST==='1'?{version:'full-run-first-v1',firstFullRunGuaranteed:true,
        screening:competitiveReviews?'new-signature strength estimation plus two-stage competitive admission of cap pauses; no permanent prescreen elimination':'new-signature strength estimation plus paired admission of queued cap pauses; no permanent prescreen elimination',
        mixture:'equal total player weight, equal eligible team weights; all publication outcomes fresh',skillDataSha256}
        :override?{...override.policy,classifier:'existing SimData debuffer rules; frozen low-score threshold 20444',skillDataSha256,mixture:'equal total player weight, equal retained idea weights; all publication outcomes fresh',stageProvenance:override.stageProvenance}: {withinIdeaPolicyTie:.01,betweenIdeaPracticalGap:.02,
        pairedIntervals:'Bonferroni-adjusted Wilson discordance-difference bounds, 95% within each player',
        classifier:'existing SimData debuffer rules; frozen low-score threshold 20444',skillDataSha256,
        mixture:'equal total player weight, equal retained idea weights; all publication outcomes fresh'},
    publication:{sharedAnalysisCorpus:true,analysisCorpus:'owner-weighted-competitive-mixture',
        notes:process.env.CM20_FULL_RUN_FIRST==='1'?`Screening estimates matchmaking strength only. Every eligible team receives full-run evaluation. All ${formatRacePhrase(budget)} publication races count for all three participating teams.`:`Screening outcomes are selection-only. All ${formatRacePhrase(budget)} publication races count for all three participating teams.`}};
db.prepare('INSERT INTO study_metadata VALUES(?,?)').run('manifest',JSON.stringify(manifest));
db.exec('COMMIT');
assert.equal(db.prepare('SELECT COUNT(*) AS n FROM matchups').get().n,budget);
assert.equal(db.prepare('PRAGMA foreign_key_check').all().length,0);
assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check,'ok');
db.close();
writeFileSync(join(output,'selection.json'),JSON.stringify({policy:manifest.selection,players:decisions,
    teams:teams.map(t=>({id:t.id,ownerIndex:t.owner_index,focalN:t.n,focalWins:t.wins,rate:t.rate,ci95:t.n?wilson(t.wins,t.n):null,
        memberWins:t.memberWins,roles:t.roles,ideaKey:hash(t.publicationIdea),selected:selected.includes(t),plannedAppearances:t.plannedAppearances??0,
        matchmakingStrength:t.matchmakingStrength,strengthSource:t.strengthSource,strengthBand:t.strengthBand})),
    pairedComparisons:[...comparisonCache.values()]},null,2)+'\n');
writeFileSync(join(output,'review-decisions.json'),JSON.stringify({sourceSha256:screeningManifest.sourceSha256,reviews:reviewDecisions})+'\n');
const catalogueDb=new DatabaseSync(join(output,'team-catalog.private.sqlite'));
catalogueDb.exec(`PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
CREATE TABLE players(owner_index INTEGER PRIMARY KEY,viewer_id TEXT NOT NULL UNIQUE);
CREATE TABLE teams(id INTEGER PRIMARY KEY,owner_index INTEGER NOT NULL REFERENCES players(owner_index),signature TEXT NOT NULL,publication_idea_key TEXT NOT NULL,roles_json TEXT NOT NULL,planned_appearances INTEGER NOT NULL,UNIQUE(owner_index,signature));
CREATE TABLE team_sources(team_id INTEGER NOT NULL REFERENCES teams(id),source_sequence INTEGER NOT NULL,collected_at TEXT NOT NULL,metadata_json TEXT NOT NULL,PRIMARY KEY(team_id,source_sequence)); BEGIN`);
const insertPlayer=catalogueDb.prepare('INSERT INTO players VALUES(?,?)');
for(const player of sidecar.players)insertPlayer.run(player.ownerIndex,String(player.viewerId));
const insertCatalogueTeam=catalogueDb.prepare('INSERT INTO teams VALUES(?,?,?,?,?,?)');
const insertCatalogueSource=catalogueDb.prepare('INSERT INTO team_sources VALUES(?,?,?,?)');
const readSources=sidecarDb.prepare('SELECT source_sequence,collected_at,metadata_json FROM team_sources WHERE team_id=? ORDER BY source_sequence');
for(const t of selected) {
    insertCatalogueTeam.run(t.id,t.owner_index,t.signature,hash(t.publicationIdea),JSON.stringify(t.roles),t.plannedAppearances);
    let sources=0;
    for(const s of readSources.iterate(t.id)) { insertCatalogueSource.run(t.id,s.source_sequence,s.collected_at,s.metadata_json);sources++; }
    assert.ok(sources>0,`Selected team ${t.id} has no capture sources`);
}
catalogueDb.exec('COMMIT');
assert.equal(catalogueDb.prepare('SELECT COUNT(*) AS n FROM teams').get().n,selected.length);
assert.equal(catalogueDb.prepare('SELECT COUNT(*) AS n FROM teams t JOIN players p ON p.owner_index=t.owner_index WHERE p.viewer_id IS NULL').get().n,0);
assert.equal(catalogueDb.prepare('PRAGMA foreign_key_check').all().length,0);
assert.equal(catalogueDb.prepare('PRAGMA integrity_check').get().integrity_check,'ok');
catalogueDb.close();
sidecarDb.close();
writeFileSync(join(output,'schedule-verification.json'),JSON.stringify({races:raceId,allGeneratedTriplesDistinctPlayers:true,
    playerQuotasVerified:true,withinPlayerIdeaQuotasVerified:true,foreignKeysValid:true,sqliteIntegrity:'ok',
    slotsByPlayer:slotCounts,gatesByRunner:gateCounts,matchmaking:matchmakingAudit},null,2)+'\n');
const submissionHash=createHash('sha256');for await(const chunk of createReadStream(databasePath))submissionHash.update(chunk);
manifest.sqliteSha256=submissionHash.digest('hex');
console.log('Compressing prepared publication catalogue');
await pipeline(createReadStream(databasePath),createGzip({level:6}),createWriteStream(databasePath+'.gz'));
writeFileSync(join(output,'manifest.json'),JSON.stringify(manifest,null,2)+'\n');
console.log(JSON.stringify({...manifest,databasePath,compressedPath:databasePath+'.gz'}));
