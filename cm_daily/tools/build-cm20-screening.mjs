import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { readFileSync, readdirSync, mkdirSync, writeFileSync, existsSync, createReadStream, createWriteStream } from 'node:fs';
import { resolve, join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { createGzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';

const source = resolve(process.argv[2] ?? 'assets/room_details/800023');
const output = resolve(process.argv[3] ?? 'tmp/cm20-prescreen-20260916');
let budget = Number(process.env.CM20_SCREEN_BUDGET ?? 1_000_000);
const basename = process.env.CM20_JOB_BASENAME ?? '-cm20-prescreen-20260916-001';
assert.match(basename,/^-[a-z0-9-]+$/);
const setup = process.env.CM_DAILY_SETUP ? JSON.parse(process.env.CM_DAILY_SETUP) : { race_instance_id: 800023, race_type: 8, season: 4, weather: 2, ground_condition: 2, start_time_type: 1 };
const courseId = Number(process.env.CM_DAILY_COURSE_ID ?? 10506);
assert.ok(Number.isInteger(courseId) && courseId > 0);
const styles = ['Nige', 'Senko', 'Sashi', 'Oikomi', 'Oonige'];
const hash = value => createHash('sha256').update(value).digest('hex');
const json = value => JSON.stringify(value);
function integer(value, name, min, max) {
    assert.ok(Number.isInteger(value) && value >= min && value <= max, `Invalid ${name}: ${value}`);
    return value;
}
const generatorSeed = process.env.CM20_GENERATOR_SEED ? Number(process.env.CM20_GENERATOR_SEED) : randomBytes(4).readUInt32LE();
let rng = generatorSeed || 1;
function random() { rng ^= rng << 13; rng ^= rng >>> 17; rng ^= rng << 5; return (rng >>> 0) / 4294967296; }
function pick(n) { return Math.floor(random() * n); }
function shuffle(values) {
    const a = [...values];
    for (let i = a.length - 1; i > 0; i--) { const j = pick(i + 1); [a[i], a[j]] = [a[j], a[i]]; }
    return a;
}
const sourceHash = createHash('sha256');
const owners = new Map();
mkdirSync(output, { recursive: true });
const cataloguePath = join(output, 'team-catalog.private.sqlite');
assert.ok(!existsSync(cataloguePath), 'Refusing to overwrite an existing private catalogue.');
const catalogueDb = new DatabaseSync(cataloguePath);
catalogueDb.exec(`PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
CREATE TABLE staged_sources(
    source_sequence INTEGER PRIMARY KEY,
    owner_viewer_id TEXT NOT NULL,
    signature TEXT NOT NULL,
    collected_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL
);
CREATE INDEX staged_sources_team ON staged_sources(owner_viewer_id,signature,source_sequence);
CREATE TABLE players(
    owner_index INTEGER PRIMARY KEY,
    viewer_id TEXT NOT NULL UNIQUE
);
CREATE TABLE teams(
    id INTEGER PRIMARY KEY,
    owner_index INTEGER NOT NULL REFERENCES players(owner_index),
    signature TEXT NOT NULL,
    idea_key TEXT NOT NULL,
    focal_races INTEGER NOT NULL,
    total_appearances INTEGER NOT NULL,
    UNIQUE(owner_index,signature)
);
CREATE TABLE team_sources(
    team_id INTEGER NOT NULL REFERENCES teams(id),
    source_sequence INTEGER NOT NULL,
    collected_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL,
    PRIMARY KEY(team_id,source_sequence)
);
CREATE TABLE reused_owners(owner_index INTEGER PRIMARY KEY REFERENCES players(owner_index),data_json TEXT NOT NULL);
CREATE TABLE strength_priors(owner_index INTEGER PRIMARY KEY REFERENCES players(owner_index),viewer_id TEXT NOT NULL,data_json TEXT NOT NULL);
CREATE TABLE paused_reviews(team_id INTEGER PRIMARY KEY,reference_team_id INTEGER NOT NULL);
BEGIN`);
const insertStagedSource = catalogueDb.prepare('INSERT INTO staged_sources(owner_viewer_id,signature,collected_at,metadata_json) VALUES(?,?,?,?)');
let captures = 0;
for (const filename of readdirSync(source).filter(f => f.endsWith('.json')).sort()) {
    const bytes = readFileSync(join(source, filename));
    sourceHash.update(filename).update(bytes);
    const capture = JSON.parse(bytes);
    const room = capture.room_info;
    assert.equal(room.entry_num, 9, `${filename}: entry_num`);
    if (capture.campaign_id) assert.equal(capture.campaign_id, process.env.CM_DAILY_CAMPAIGN ?? 'cm20');
    for (const key of ['race_instance_id', 'season', 'weather', 'ground_condition']) assert.equal(room[key], setup[key], `${filename}: ${key}`);
    const owner = String(capture.team_key.owner_viewer_id);
    assert.equal(String(capture.owner.viewer_id), owner);
    const raw = [...capture.room_user_detail.trained_chara_array];
    assert.equal(raw.length, 3);
    assert.deepEqual(raw.map(r => r.trained_chara_id).sort((a,b) => a-b), [...capture.team_key.owner_trained_chara_ids].sort((a,b) => a-b));
    // Stable runner order across revisions improves paired comparisons.
    raw.sort((a,b) => a.card_id - b.card_id || a.running_style - b.running_style || a.trained_chara_id - b.trained_chara_id);
    const runners = raw.map((r, i) => {
        assert.equal(String(r.viewer_id), owner);
        const aptitude = key => integer(r[key], key, 1, 8);
        const style = integer(r.running_style, 'running_style', 1, 5);
        return { source_input_index: i, team_member_id: i + 1, frame_order: i + 1,
            has_viewer_id: r.viewer_id !== 0, team_id: 1,
            stats: { speed: integer(r.speed, 'speed', 0, 10000), stamina: integer(r.stamina, 'stamina', 0, 10000),
                power: integer(r.power, 'power', 0, 10000), guts: integer(r.guts, 'guts', 0, 10000), wisdom: integer(r.wiz, 'wiz', 0, 10000) },
            running_style: styles[style - 1], motivation: 5, single_mode_team_rank: 0,
            single_mode_win_count: integer(r.wins, 'wins', 0, 10000), fan_count: integer(r.fans, 'fans', 0, 2147483647),
            aptitudes: { distance: ['short','mile','middle','long'].map(k => aptitude(`proper_distance_${k}`)),
                running_style: ['nige','senko','sashi','oikomi'].map(k => aptitude(`proper_running_style_${k}`)),
                ground: ['turf','dirt'].map(k => aptitude(`proper_ground_${k}`)) },
            skills: r.skill_array.map(s => ({ skill_id: integer(s.skill_id, 'skill_id', 1, 2147483647), level: integer(s.level, 'skill level', 1, 10) })).sort((a,b) => a.skill_id-b.skill_id),
        };
    });
    // Preserve pre-Carnival identities and bench history while retaining the skill in simulator inputs.
    const signature = hash(json({cards:raw.map(r=>r.card_id),runners:runners.map(r => ({
        ...r, skills:r.skills.filter(s => s.skill_id !== 1000013),
    }))}));
    // Conservative idea groups: exact card/style composition; no guessed debuffer classification.
    const idea = json(raw.map(r => [r.card_id, r.running_style]));
    if (!owners.has(owner)) owners.set(owner, new Map());
    const variants = owners.get(owner);
    const metadata = { filename, collectedAt: capture.collected_at,
        members: raw.map(r => ({ card: r.card_id, trainedId: r.trained_chara_id, score: r.rank_score,
            deck: r.support_card_list, parents: r.succession_chara_array })) };
    insertStagedSource.run(owner, signature, capture.collected_at, json(metadata));
    if (!variants.has(signature)) variants.set(signature, { signature, idea, runners });
    captures++;
}
catalogueDb.exec('COMMIT');
const priors = process.env.CM20_PRIORS ? JSON.parse(readFileSync(process.env.CM20_PRIORS)) : {owners:[]};
const resetExclusions=process.env.CM20_RESET_EXCLUSIONS==='1';
const exclusions=new Map((resetExclusions?[]:priors.excludedOwners??[]).map(p=>[String(p.viewerId),p.catalogueSignatures]));
const excludedTeams=new Map();
// Only evidence-based retirements are final. Cap exclusions enter a serviced
// review queue and are not ordinary focal teams or opponents while paused.
for(const entry of priors.excludedTeams??[]){
    if(entry.reason==='retained-team cap')continue;
    const owner=String(entry.viewerId);if(!excludedTeams.has(owner))excludedTeams.set(owner,new Set());
    excludedTeams.get(owner).add(entry.signature);
}
const pausedByOwner=new Map();
for(const entry of priors.pausedTeams??[]) {
    const owner=String(entry.viewerId);if(!pausedByOwner.has(owner))pausedByOwner.set(owner,new Map());
    pausedByOwner.get(owner).set(entry.signature,entry);
}
const reviews=[];const reviewReferences=new Set();let reviewCost=0;
const reviewEnabled=process.env.CM20_PAUSED_REVIEWS==='1';
const reviewRaces=500;const reviewBudget=Math.floor(Math.min(1_000_000,budget/3,Number(process.env.CM20_REVIEW_BUDGET??1_000_000)));
assert.ok(Number.isInteger(reviewBudget)&&reviewBudget>=0);
function reviewStrength(entry) {
    const rate=entry.rate??0,n=entry.n;
    if(!(n>0))return rate;
    const z=1.959963984540054,z2=z*z;
    return (rate+z2/(2*n)-z*Math.sqrt(rate*(1-rate)/n+z2/(4*n*n)))/(1+z2/n);
}
const queued=[...(priors.pausedTeams??[])].sort((a,b)=>
    Number(Boolean(a.lastReviewedAt))-Number(Boolean(b.lastReviewedAt))
    ||(a.lastReviewedAt??'').localeCompare(b.lastReviewedAt??'')
    ||reviewStrength(b)-reviewStrength(a)
    ||(a.pausedAt??'').localeCompare(b.pausedAt??'')
    ||String(a.viewerId).localeCompare(String(b.viewerId))||a.signature.localeCompare(b.signature));
const reviewPriorByOwner=new Map(priors.owners.map(p=>[String(p.viewerId),p]));
const boundaryByOwner=new Map();const reviewSignatures=new Map();
if(reviewEnabled)for(const entry of queued) {
    if(reviewCost+reviewRaces>reviewBudget)break;
    const owner=String(entry.viewerId),variants=owners.get(owner),prior=reviewPriorByOwner.get(owner);
    if(!variants?.has(entry.signature)||excludedTeams.get(owner)?.has(entry.signature)||reviewSignatures.get(owner)?.has(entry.signature))continue;
    if(!boundaryByOwner.has(owner))boundaryByOwner.set(owner,(prior?.publicationEvidence??[]).filter(e=>prior.selectedSignatures?.includes(e.signature)
        &&variants.has(e.signature)&&!pausedByOwner.get(owner)?.has(e.signature)&&!excludedTeams.get(owner)?.has(e.signature))
        .sort((a,b)=>a.rate-b.rate||a.signature.localeCompare(b.signature))[0]);
    const boundary=boundaryByOwner.get(owner);
    if(!boundary)continue;
    const referenceKey=json([owner,boundary.signature]);
    const cost=reviewRaces*(reviewReferences.has(referenceKey)?1:2);
    if(reviewCost+cost>reviewBudget)continue;
    reviews.push({owner,candidate:entry.signature,reference:boundary.signature});
    reviewCost+=cost;reviewReferences.add(referenceKey);
    if(!reviewSignatures.has(owner))reviewSignatures.set(owner,new Set());
    reviewSignatures.get(owner).add(entry.signature);
}
const populations = [...owners.entries()].filter(([owner,variants])=>JSON.stringify([...variants.keys()].sort())!==JSON.stringify(exclusions.get(owner))).map(([owner,variants])=>[
    owner,new Map([...variants].filter(([signature])=>!excludedTeams.get(owner)?.has(signature)
        &&(!pausedByOwner.get(owner)?.has(signature)||reviewSignatures.get(owner)?.has(signature))))
]).filter(([,variants])=>variants.size>0).sort(([a],[b]) => a.localeCompare(b)).map(([owner, variants], ownerIndex) => {
    const teams = [...variants.values()].sort((a,b) => a.signature.localeCompare(b.signature));
    return { owner, ownerIndex, teams };
});
assert.ok(populations.length >= 3);
const teams = populations.flatMap(p => p.teams.map(t => Object.assign(t, { id: 0, ownerIndex: p.ownerIndex })));
teams.forEach((t, id) => t.id = id);
for (const p of populations) {
    const ideas = new Map();
    for (const t of p.teams) { if (!ideas.has(t.idea)) ideas.set(t.idea, []); ideas.get(t.idea).push(t); }
    p.ideas = [...ideas.values()];
}
// Remainder assignments are shuffled, so filenames or owners do not determine extra budget.
const priorByOwner = new Map(priors.owners.map(p=>[String(p.viewerId),p]));
const fullRunFirst = process.env.CM20_FULL_RUN_FIRST === '1';
const reusable = fullRunFirst ? [] : populations.filter(p=>{
    const old=priorByOwner.get(p.owner);
    return old && JSON.stringify([...old.catalogueSignatures].sort())===JSON.stringify(p.teams.map(t=>t.signature).sort())
        && old.selectedSignatures.length>0 && old.selectedSignatures.every(s=>p.teams.some(t=>t.signature===s));
});
// A changed field invalidates old selection assumptions even for unchanged players.
if(reusable.length < populations.length*.8 || process.env.CM20_FORCE_SCREEN==='1') reusable.length=0;
for(let i=reusable.length-1;i>=0;i--)if(priorByOwner.get(reusable[i].owner).forceScreen)reusable.splice(i,1);
const reusedOwners=new Set(reusable.map(p=>p.ownerIndex));
// Recalibrate a small rotating sample, and obtain current bulk engine provenance.
for(const p of shuffle(reusable).slice(0,Math.max(3,Math.ceil(reusable.length*.05)))) reusedOwners.delete(p.ownerIndex);
// Under full-run-first, screening estimates strength; it never selects survivors.
const knownSignatures = new Map(priors.owners.map(p => [String(p.viewerId), new Set((p.publicationEvidence ?? []).map(e => e.signature))]));
let focalTeams=fullRunFirst
    ? teams.filter(t=>process.env.CM20_FORCE_SCREEN==='1' || !knownSignatures.get(populations[t.ownerIndex].owner)?.has(t.signature))
    : teams.filter(t=>!reusedOwners.has(t.ownerIndex));
const reviewIds=new Set();
for(const review of reviews) {
    const p=populations.find(p=>p.owner===review.owner);
    const candidate=p.teams.find(t=>t.signature===review.candidate),reference=p.teams.find(t=>t.signature===review.reference);
    assert.ok(candidate&&reference);review.candidateId=candidate.id;review.referenceId=reference.id;
    reviewIds.add(candidate.id);reviewIds.add(reference.id);
    catalogueDb.prepare('INSERT INTO paused_reviews VALUES(?,?)').run(candidate.id,reference.id);
}
focalTeams=focalTeams.filter(t=>!reviewIds.has(t.id));
// With no new arrivals, a small anchor sample keeps the simulator/provenance
// path valid and calibrates matchmaking against the current field.
const calibrationOnly=fullRunFirst && !focalTeams.length;
if(calibrationOnly) {
    focalTeams=shuffle(teams.filter(t=>!pausedByOwner.get(populations[t.ownerIndex].owner)?.has(t.signature)&&!reviewIds.has(t.id))).slice(0,3);
    budget=reviewCost+Math.min(budget-reviewCost,focalTeams.length?3000:0);
}
const ordinaryBudget=budget-reviewCost;
assert.ok(process.env.CM20_SCREEN_PLAN||budget>=focalTeams.length,'Prescreen budget cannot cover every uncertain candidate');
const extra = new Set(shuffle(focalTeams.map(t => t.id)).slice(0, focalTeams.length?ordinaryBudget % focalTeams.length:0));
const focalIds=new Set(focalTeams.map(t=>t.id));
for (const t of teams) t.quota = reviewIds.has(t.id)?reviewRaces:!focalIds.has(t.id)?0:Math.floor(ordinaryBudget / focalTeams.length) + Number(extra.has(t.id));
for(const p of populations) {
    if(fullRunFirst) {
        const old=priorByOwner.get(p.owner);
        const previous=p.teams.filter(t=>old?.selectedSignatures?.includes(t.signature));
        p.opponents=previous.length?previous:p.teams.filter(t=>!pausedByOwner.get(p.owner)?.has(t.signature));
        assert.ok(p.opponents.length,'A paused challenger cannot be the only opponent representative');
    } else if(reusedOwners.has(p.ownerIndex)) {
        const old=priorByOwner.get(p.owner); p.opponents=p.teams.filter(t=>old.selectedSignatures.includes(t.signature));
    } else p.opponents=p.teams;
    const ideas=new Map();for(const t of p.opponents){if(!ideas.has(t.idea))ideas.set(t.idea,[]);ideas.get(t.idea).push(t);}p.ideas=[...ideas.values()];
}
const adaptivePlan=process.env.CM20_SCREEN_PLAN?JSON.parse(readFileSync(process.env.CM20_SCREEN_PLAN)):null;
if(adaptivePlan){
 assert.equal(adaptivePlan.sourceSha256,sourceHash.copy().digest('hex'),'Adaptive plan capture identity changed');
 for(const t of teams)t.quota=integer(adaptivePlan.quotas[String(t.id)]??0,'adaptive quota',0,budget);
 assert.equal(teams.reduce((n,t)=>n+t.quota,0),budget,'Adaptive plan must spend exactly this stage budget');
 for(const p of populations){
  const ids=adaptivePlan.opponentTeamIds[String(p.ownerIndex)];
  assert.ok(Array.isArray(ids)&&ids.length>0,'Every player needs a frozen opponent mixture');
  const selected=p.teams.filter(t=>ids.includes(t.id));assert.equal(selected.length,ids.length);
  const ideas=new Map();for(const t of selected){if(!ideas.has(t.idea))ideas.set(t.idea,[]);ideas.get(t.idea).push(t);}p.ideas=[...ideas.values()];
 }
}
const chooseTeam = p => { const idea = p.ideas[pick(p.ideas.length)]; return idea[pick(idea.length)]; };
const databasePath = join(output, basename+'.sqlite');
assert.ok(!existsSync(databasePath), 'Refusing to overwrite an existing submission; choose a new output directory.');
const db = new DatabaseSync(databasePath);
db.exec(`PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
CREATE TABLE teams(id INTEGER PRIMARY KEY CHECK(id>=0), runners_json TEXT NOT NULL, owner_index INTEGER NOT NULL, idea_key TEXT NOT NULL, signature TEXT NOT NULL);
CREATE TABLE matchups(id INTEGER PRIMARY KEY CHECK(id>=0), team0 INTEGER NOT NULL REFERENCES teams(id), team1 INTEGER NOT NULL REFERENCES teams(id), team2 INTEGER NOT NULL REFERENCES teams(id), seed INTEGER NOT NULL CHECK(seed BETWEEN -2147483648 AND 2147483647), course_id INTEGER NOT NULL, setup_json TEXT NOT NULL, gates BLOB NOT NULL DEFAULT X'010203040506070809' CHECK(length(gates)=9), focal_team INTEGER NOT NULL REFERENCES teams(id), focal_slot INTEGER NOT NULL, context_id INTEGER NOT NULL);
CREATE TABLE study_metadata(key TEXT PRIMARY KEY, value_json TEXT NOT NULL);`);
const insertTeam = db.prepare('INSERT INTO teams VALUES(?,?,?,?,?)');
const insertRace = db.prepare('INSERT INTO matchups VALUES(?,?,?,?,?,?,?,?,?,?,?)');
const insertMeta = db.prepare('INSERT INTO study_metadata VALUES(?,?)');
const opponentCounts = populations.map(() => 0);
const exposures = teams.map(() => 0);
const setupJson = json(setup);
let raceId = 0, contextId = 0;
db.exec('BEGIN');
for (const t of teams) insertTeam.run(t.id, json(t.runners), t.ownerIndex, hash(t.idea), t.signature);
for (const p of shuffle(populations)) {
    const rounds = Math.max(...p.teams.map(t => t.quota));
    for (let round = 0; round < rounds; round++) {
        let a, b;
        do { a = pick(populations.length); } while (a === p.ownerIndex);
        do { b = pick(populations.length); } while (b === p.ownerIndex || b === a);
        const opponentA = chooseTeam(populations[a]), opponentB = chooseTeam(populations[b]);
        const seed = (random() * 4294967296) | 0;
        const focalSlot = round % 3;
        const gates = Buffer.from(shuffle([1,2,3,4,5,6,7,8,9]));
        const reverse = pick(2);
        for (const t of p.teams) {
            if (round >= t.quota) continue;
            const slots = reverse ? [opponentB, opponentA] : [opponentA, opponentB];
            slots.splice(focalSlot, 0, t);
            assert.equal(new Set(slots.map(x => x.ownerIndex)).size, 3);
            insertRace.run(raceId++, ...slots.map(x => x.id), seed, courseId, setupJson, gates, t.id, focalSlot, contextId);
            opponentCounts[a]++; opponentCounts[b]++;
            for (const s of slots) exposures[s.id]++;
            if (raceId % 100000 === 0) { db.exec('COMMIT; BEGIN'); console.log(`Scheduled ${raceId} races`); }
        }
        contextId++;
    }
}
assert.equal(raceId, budget);
const manifest = { schemaVersion: 1, stage: 'prescreen', source, sourceSha256: sourceHash.digest('hex'),
    ...(fullRunFirst?{selectionPolicy:'full-run-first-v1',purpose:'new-team strength estimation and reversible paused-team admission',calibrationOnly}:{}),
    pausedReview:{enabled:reviewEnabled,challengers:reviews.length,references:reviewReferences.size,races:reviewCost,racesPerComparisonTeam:reviewRaces,
        maximumRaces:1_000_000,maximumChallengersPerPlayer:null,sharedReferences:true,
        priority:'never reviewed first; then oldest review; then historical lower 95% win-rate bound',
        ...(process.env.CM20_COMPETITIVE_REVIEWS==='1'?{policy:'competitive-v1',firstPassBudget:500_000,continuationBudget:500_000,maximumReturningTeamsPerPlayer:2}: {})},
    captures, teams: teams.length, players: populations.length, ideas: populations.reduce((n,p) => n+p.ideas.length,0),
    races: raceId, focalRaces: [Math.min(...teams.map(t => t.quota)), Math.max(...teams.map(t => t.quota))],
    setup, courseId, motivation: 5, generatorSeed, reusedPlayers:reusedOwners.size, uncertainTeams:focalTeams.length,
    opponentPlayerAppearances: { min: Math.min(...opponentCounts), max: Math.max(...opponentCounts), expected: 2*budget/populations.length },
    method: 'Equal focal budget per normalized candidate; opponents uniform by player, then idea, then variant; paired contexts within player; independent publication round.',
    defaults: { single_mode_team_rank: '0: room-match captures contain no TT team rank', start_time_type: '1: standard daytime room-match setup' },
};
insertMeta.run('manifest', json(manifest));
db.exec('COMMIT');
assert.equal(db.prepare('SELECT COUNT(*) AS n FROM matchups').get().n, budget);
assert.equal(db.prepare('SELECT COUNT(*) AS n FROM matchups m JOIN teams a ON a.id=m.team0 JOIN teams b ON b.id=m.team1 JOIN teams c ON c.id=m.team2 WHERE a.owner_index=b.owner_index OR a.owner_index=c.owner_index OR b.owner_index=c.owner_index').get().n, 0);
assert.equal(db.prepare('PRAGMA foreign_key_check').all().length, 0);
assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
const focalCounts = new Map(db.prepare('SELECT focal_team,COUNT(*) AS n FROM matchups GROUP BY focal_team').all().map(r => [r.focal_team,r.n]));
for (const t of teams) assert.equal(focalCounts.get(t.id)??0, t.quota);
db.close();
const submissionHash = createHash('sha256');
for await (const chunk of createReadStream(databasePath)) submissionHash.update(chunk);
manifest.sqliteSha256 = submissionHash.digest('hex');
// The private catalogue is normalized and written incrementally.  In particular,
// never JSON.stringify every capture's deck/parent metadata as one V8 string.
// Owner identity is stored separately and constrained one-to-one with owner_index.
catalogueDb.exec('BEGIN');
const insertPlayer = catalogueDb.prepare('INSERT INTO players VALUES(?,?)');
for (const p of populations) insertPlayer.run(p.ownerIndex,p.owner);
const insertCatalogueTeam = catalogueDb.prepare('INSERT INTO teams VALUES(?,?,?,?,?,?)');
for (const t of teams) insertCatalogueTeam.run(t.id,t.ownerIndex,t.signature,hash(t.idea),t.quota,exposures[t.id]);
catalogueDb.exec(`INSERT INTO team_sources(team_id,source_sequence,collected_at,metadata_json)
    SELECT t.id,s.source_sequence,s.collected_at,s.metadata_json
    FROM staged_sources s JOIN players p ON p.viewer_id=s.owner_viewer_id
    JOIN teams t ON t.owner_index=p.owner_index AND t.signature=s.signature
    ORDER BY t.id,s.source_sequence`);
const insertReused = catalogueDb.prepare('INSERT INTO reused_owners VALUES(?,?)');
for (const p of reusable.filter(p=>reusedOwners.has(p.ownerIndex)))
    insertReused.run(p.ownerIndex,json({ownerIndex:p.ownerIndex,...priorByOwner.get(p.owner)}));
// Publication matchmaking uses exact-signature evidence from yesterday even
// for the rotating calibration sample that was deliberately screened again.
if(process.env.CM20_FORCE_SCREEN!=='1') {
    const insertStrength = catalogueDb.prepare('INSERT INTO strength_priors VALUES(?,?,?)');
    for(const p of populations) {
        const prior=priorByOwner.get(p.owner);
        if(prior?.publicationEvidence?.length)
            insertStrength.run(p.ownerIndex,p.owner,json(prior.publicationEvidence));
    }
}
catalogueDb.exec('DROP TABLE staged_sources; COMMIT');
catalogueDb.exec('VACUUM');
assert.equal(catalogueDb.prepare('SELECT COUNT(*) AS n FROM players').get().n,populations.length);
assert.equal(catalogueDb.prepare('SELECT COUNT(*) AS n FROM teams').get().n,teams.length);
assert.equal(catalogueDb.prepare('SELECT COUNT(*) AS n FROM teams t LEFT JOIN team_sources s ON s.team_id=t.id WHERE s.team_id IS NULL').get().n,0);
assert.equal(catalogueDb.prepare('SELECT COUNT(*) AS n FROM teams t JOIN players p ON p.owner_index=t.owner_index WHERE p.viewer_id IS NULL').get().n,0);
assert.equal(catalogueDb.prepare('PRAGMA foreign_key_check').all().length,0);
assert.equal(catalogueDb.prepare('PRAGMA integrity_check').get().integrity_check,'ok');
catalogueDb.close();
await pipeline(createReadStream(databasePath), createGzip({ level: 6 }), createWriteStream(databasePath + '.gz'));
writeFileSync(join(output, 'manifest.json'), json(manifest) + '\n');
console.log(json({ ...manifest, databasePath, compressedPath: databasePath + '.gz' }));
