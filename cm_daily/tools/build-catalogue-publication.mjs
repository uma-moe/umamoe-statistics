import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { createReadStream, createWriteStream, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { pipeline } from 'node:stream/promises';
import { createGzip } from 'node:zlib';

const stagePath = resolve(process.argv[2] ?? '');
const output = resolve(process.argv[3] ?? '');
assert.ok(stagePath && output, 'Usage: node build-catalogue-publication.mjs <stage.sqlite> <output-dir>');

const rawBudget = (process.env.CM_FULL_BUDGET || process.env.CM20_FULL_BUDGET || '30000000').trim();
const budget = Number(rawBudget);
assert.ok(Number.isInteger(budget) && budget > 0, `Invalid CM_FULL_BUDGET/CM20_FULL_BUDGET: ${rawBudget}`);
const basename = process.env.CM20_JOB_BASENAME ?? '-umamoe-backfill-publication';
assert.match(basename, /^-[a-z0-9-]+$/);

const hash = (value) => createHash('sha256').update(value).digest('hex');
const generatorSeed = process.env.CM20_GENERATOR_SEED
    ? Number(process.env.CM20_GENERATOR_SEED)
    : randomBytes(4).readUInt32LE();
let rng = generatorSeed || 1;
function random() {
    rng ^= rng << 13;
    rng ^= rng >>> 17;
    rng ^= rng << 5;
    return (rng >>> 0) / 4294967296;
}
function pick(n) {
    return Math.floor(random() * n);
}
function shuffle(values) {
    const a = [...values];
    for (let i = a.length - 1; i > 0; i--) {
        const j = pick(i + 1);
        [a[i], a[j]] = [a[j], a[i]];
    }
    return a;
}

const stageDb = new DatabaseSync(stagePath, { readOnly: true });
assert.equal(stageDb.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
const stageMeta = JSON.parse(
    stageDb.prepare("SELECT value_json FROM meta WHERE key='snapshot_meta'").get().value_json,
);
const courseId = Number(stageMeta.courseId);
assert.ok(Number.isInteger(courseId) && courseId > 0, `Invalid courseId: ${courseId}`);
const setup = stageMeta.setup;
assert.ok(setup && Number.isInteger(setup.race_instance_id), 'Missing setup in staged metadata');
const collectedAt = stageMeta.collectedAt;
assert.ok(typeof collectedAt === 'string' && collectedAt.length > 0, 'Missing collectedAt');

const players = stageDb
    .prepare('SELECT owner_index AS ownerIndex, owner_key AS ownerKey FROM players ORDER BY owner_index')
    .all();
assert.ok(players.length >= 3, 'At least 3 distinct owners are required');
for (let i = 0; i < players.length; i++) {
    assert.equal(players[i].ownerIndex, i, 'owner_index must be contiguous 0..N-1');
}

const effectiveStyleName = (r) =>
    r.running_style === 'Nige' && r.skills.some((s) => s.skill_id === 202051) ? 'Oonige' : r.running_style;
const styleCode = { Nige: 1, Senko: 2, Sashi: 3, Oikomi: 4, Oonige: 5 };

const teams = [];
const byOwner = Array.from({ length: players.length }, () => []);
for (const row of stageDb
    .prepare(
        'SELECT id, owner_index, signature, runners_json, cards_json, roles_json, prior_wins, prior_n FROM active_teams ORDER BY id',
    )
    .iterate()) {
    assert.equal(row.id, teams.length, 'active_teams.id must be contiguous 0..M-1');
    const runners = JSON.parse(row.runners_json);
    const cards = JSON.parse(row.cards_json);
    const roles = JSON.parse(row.roles_json);
    assert.equal(runners.length, 3);
    assert.equal(cards.length, 3);
    assert.equal(roles.length, 3);
    const publicationIdea = JSON.stringify(
        runners
            .map((r, i) =>
                roles[i] === 'debuffer'
                    ? ['debuffer', effectiveStyleName(r)]
                    : ['carry', cards[i], effectiveStyleName(r)],
            )
            .sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
    );
    const archetypeKey = runners
        .map((r, i) => (roles[i] === 'debuffer' ? 6 : styleCode[effectiveStyleName(r)]))
        .sort((a, b) => a - b)
        .join('-');
    const team = {
        id: row.id,
        owner_index: row.owner_index,
        signature: row.signature,
        roles,
        ideaKey: hash(publicationIdea),
        archetypeKey,
        priorWins: row.prior_wins,
        priorN: row.prior_n,
        plannedQuota: 0,
        plannedAppearances: 0,
        matchmakingStrength: 1 / 3,
        strengthSource: 'fallback',
        strengthBand: 0,
        archetype: 0,
    };
    teams.push(team);
    byOwner[row.owner_index].push(team);
}

const populations = players.map((p) => {
    const owned = byOwner[p.ownerIndex];
    assert.ok(owned.length > 0, `Owner ${p.ownerIndex} has no active teams`);
    return { ownerIndex: p.ownerIndex, teams: shuffle(owned), cursor: 0, quota: 0 };
});

const fullBlocks = Math.floor(budget / populations.length);
const tailRaces = budget - fullBlocks * populations.length;
const tailBase = Math.floor((tailRaces * 3) / populations.length);
const tailExtra = (tailRaces * 3) % populations.length;
const extra = new Set(shuffle(populations.map((p) => p.ownerIndex)).slice(0, tailExtra));
const tailOwners = populations.flatMap((p) => Array(tailBase + Number(extra.has(p.ownerIndex))).fill(p.ownerIndex));
for (const p of populations) p.quota = fullBlocks * 3 + tailBase + Number(extra.has(p.ownerIndex));
for (const p of populations) {
    const base = Math.floor(p.quota / p.teams.length);
    const remainder = p.quota % p.teams.length;
    for (let i = 0; i < p.teams.length; i++) p.teams[i].plannedQuota = base + Number(i < remainder);
}
assert.ok(
    teams.every((t) => t.plannedQuota > 0),
    'Every active team must receive publication races; increase CM20_FULL_BUDGET',
);

const archetypeKeys = [...new Set(teams.map((t) => t.archetypeKey))].sort((a, b) =>
    a.localeCompare(b, undefined, { numeric: true }),
);
const archetypeByKey = new Map(archetypeKeys.map((key, index) => [key, index]));
for (const t of teams) t.archetype = archetypeByKey.get(t.archetypeKey);
const totalTeamSlots = budget * 3;
const globalArchetypeSlots = new Float64Array(archetypeKeys.length);
for (const p of populations) p.archetypeSlots = new Uint32Array(archetypeKeys.length);
for (const t of teams) {
    globalArchetypeSlots[t.archetype] += t.plannedQuota;
    populations[t.owner_index].archetypeSlots[t.archetype] += t.plannedQuota;
}
const opponentArchetypeWeight = (owner, archetype) => {
    const p = populations[owner];
    const denominator = totalTeamSlots - p.quota;
    assert.ok(denominator > 0);
    return (globalArchetypeSlots[archetype] - p.archetypeSlots[archetype]) / denominator;
};

const smooth = (wins, n) => (wins + 20 / 3) / (n + 20);
const strengthSources = { prior: 0, fallback: 0 };
for (const t of teams) {
    if (t.priorN > 0) {
        t.matchmakingStrength = smooth(t.priorWins, t.priorN);
        t.strengthSource = 'prior';
    } else {
        t.matchmakingStrength = 1 / 3;
        t.strengthSource = 'fallback';
    }
    strengthSources[t.strengthSource]++;
}

const requestedStrengthBands = Number(process.env.CM20_MATCHMAKING_BANDS ?? 10);
assert.ok(Number.isInteger(requestedStrengthBands) && requestedStrengthBands >= 1 && requestedStrengthBands <= 20);
const strengthBandCount = Math.min(requestedStrengthBands, Math.max(1, Math.floor(populations.length / 3)));
let cumulativeSlots = 0;
for (const t of [...teams].sort((a, b) => a.matchmakingStrength - b.matchmakingStrength || a.id - b.id)) {
    t.strengthBand = Math.min(
        strengthBandCount - 1,
        Math.floor(((cumulativeSlots + t.plannedQuota / 2) * strengthBandCount) / totalTeamSlots),
    );
    cumulativeSlots += t.plannedQuota;
}
assert.equal(cumulativeSlots, totalTeamSlots);
const strengthBandAppearances = Array(strengthBandCount).fill(0);
for (const t of teams) strengthBandAppearances[t.strengthBand] += t.plannedQuota;
assert.ok(strengthBandAppearances.every(Boolean));
const strengthBandWeights = strengthBandAppearances.map((n) => n / totalTeamSlots);
const pairCode = Array.from({ length: strengthBandCount }, () => Array(strengthBandCount));
const pairMembers = [];
for (let a = 0; a < strengthBandCount; a++) {
    for (let b = a; b < strengthBandCount; b++) {
        const code = pairMembers.length;
        pairCode[a][b] = pairCode[b][a] = code;
        pairMembers.push([a, b]);
    }
}
const pairProbabilities = pairMembers.map(([a, b]) => strengthBandWeights[a] * strengthBandWeights[b] * (a === b ? 1 : 2));
assert.ok(Math.abs(pairProbabilities.reduce((a, b) => a + b, 0) - 1) < 1e-9);

mkdirSync(output, { recursive: true });
const databasePath = join(output, `${basename}.sqlite`);
assert.ok(!existsSync(databasePath), 'Refusing to overwrite an existing prepared submission.');
const db = new DatabaseSync(databasePath);
db.exec(`PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
CREATE TABLE teams(id INTEGER PRIMARY KEY CHECK(id>=0),runners_json TEXT NOT NULL,owner_index INTEGER NOT NULL,idea_key TEXT NOT NULL,signature TEXT NOT NULL);
CREATE TABLE matchups(id INTEGER PRIMARY KEY CHECK(id>=0),team0 INTEGER NOT NULL REFERENCES teams(id),team1 INTEGER NOT NULL REFERENCES teams(id),team2 INTEGER NOT NULL REFERENCES teams(id),seed INTEGER NOT NULL CHECK(seed BETWEEN -2147483648 AND 2147483647),course_id INTEGER NOT NULL,setup_json TEXT NOT NULL,gates BLOB NOT NULL DEFAULT X'010203040506070809' CHECK(length(gates)=9),block_id INTEGER NOT NULL);
CREATE TABLE study_metadata(key TEXT PRIMARY KEY,value_json TEXT NOT NULL);`);
const insertTeam = db.prepare('INSERT INTO teams VALUES(?,?,?,?,?)');
const insertRace = db.prepare('INSERT INTO matchups VALUES(?,?,?,?,?,?,?,?,?)');

db.exec('BEGIN');
const readRunnerRow = stageDb.prepare('SELECT runners_json FROM active_teams WHERE id=?');
for (const t of teams) {
    const runnersJson = readRunnerRow.get(t.id).runners_json;
    insertTeam.run(t.id, runnersJson, t.owner_index, t.ideaKey, t.signature);
}

const slotCounts = populations.map(() => [0, 0, 0]);
const gateCounts = Array.from({ length: 9 }, () => Array(9).fill(0));
const teamCapacity = teams.length;
const pairCellCount = pairMembers.length;
const pairExposureCounts = new Uint32Array(teamCapacity * pairCellCount);
const scheduledAppearances = new Uint32Array(teamCapacity);
const archetypeCount = archetypeKeys.length;
const opponentArchetypeCounts = new Uint32Array(teamCapacity * archetypeCount);
const archetypeCompletedAppearances = new Uint32Array(teamCapacity);
const opponentStrengthSums = new Float64Array(teamCapacity);
const opponentStrengthSquares = new Float64Array(teamCapacity);
let raceId = 0;
const setupJson = JSON.stringify(setup);

function legalTriples(owners) {
    const a = shuffle(owners);
    const conflicts = (index, value) => {
        const start = index - (index % 3);
        return [start, start + 1, start + 2].some((j) => j !== index && a[j] === value);
    };
    for (let start = 0; start < a.length; start += 3) {
        while (new Set(a.slice(start, start + 3)).size < 3) {
            const i = [start, start + 1, start + 2].find((j) => conflicts(j, a[j]));
            let j;
            let attempts = 0;
            do {
                j = pick(a.length);
                assert.ok(++attempts < 100000);
            } while (Math.floor(j / 3) === Math.floor(i / 3) || conflicts(i, a[j]) || conflicts(j, a[i]));
            [a[i], a[j]] = [a[j], a[i]];
        }
    }
    return a;
}

function nextEntry(owner, slot) {
    const p = populations[owner];
    const team = p.teams[p.cursor++ % p.teams.length];
    team.plannedAppearances++;
    assert.ok(team.plannedAppearances <= team.plannedQuota);
    return { owner, team, slot };
}

const archetypeStrengthSlack = Number(process.env.CM20_ARCHETYPE_STRENGTH_SLACK ?? 0.5);
assert.ok(Number.isFinite(archetypeStrengthSlack) && archetypeStrengthSlack >= 0 && archetypeStrengthSlack <= 1);

function archetypeDeficit(team, opponentArchetype) {
    return (
        opponentArchetypeCounts[team.id * archetypeCount + opponentArchetype] -
        2 * (archetypeCompletedAppearances[team.id] + 1) * opponentArchetypeWeight(team.owner_index, opponentArchetype)
    );
}

function archetypePlacementScore(entry, knownOpponents) {
    let score = 0;
    for (const opponent of knownOpponents) {
        score += archetypeDeficit(entry.team, opponent.team.archetype);
        score += archetypeDeficit(opponent.team, entry.team.archetype);
    }
    return score;
}

function chooseEntry(pool, forbiddenOwners, contextCode, knownOpponents) {
    const probability = pairProbabilities[contextCode];
    let candidates = [];
    const window = Math.min(10, pool.length);
    for (let offset = 1; offset <= window; offset++) {
        const index = pool.length - offset;
        const entry = pool[index];
        if (forbiddenOwners.has(entry.owner)) continue;
        const id = entry.team.id;
        candidates.push({
            index,
            strength: pairExposureCounts[id * pairCellCount + contextCode] - scheduledAppearances[id] * probability,
        });
    }
    if (!candidates.length) {
        for (let index = pool.length - 1; index >= 0; index--) {
            const entry = pool[index];
            if (forbiddenOwners.has(entry.owner)) continue;
            const id = entry.team.id;
            candidates.push({
                index,
                strength: pairExposureCounts[id * pairCellCount + contextCode] - scheduledAppearances[id] * probability,
            });
        }
    }
    if (!candidates.length) return -1;
    const bestStrength = candidates.reduce((best, v) => Math.min(best, v.strength), Infinity);
    candidates = candidates.filter((v) => v.strength <= bestStrength + archetypeStrengthSlack + 1e-12);
    let best = candidates[0].index;
    let bestArchetype = archetypePlacementScore(pool[best], knownOpponents);
    for (const candidate of candidates.slice(1)) {
        const score = archetypePlacementScore(pool[candidate.index], knownOpponents);
        if (score < bestArchetype - 1e-12) {
            best = candidate.index;
            bestArchetype = score;
        }
    }
    return best;
}

let laneBandsCurrent;
function assignLanePosition({ pool, slot, race, contextCode, assigned, assignedPositions }) {
    const forbidden = new Set();
    for (let previous = 0; previous < slot; previous++) forbidden.add(assigned[previous][race].owner);
    const knownOpponents = Array.from({ length: slot }, (_, previous) => assigned[previous][race]);
    const index = chooseEntry(pool, forbidden, contextCode, knownOpponents);
    if (index >= 0) {
        const entry = pool[index];
        pool[index] = pool.at(-1);
        pool.pop();
        assigned[slot][race] = entry;
        assignedPositions.push(race);
        const id = entry.team.id;
        pairExposureCounts[id * pairCellCount + contextCode]++;
        scheduledAppearances[id]++;
        return;
    }
    for (let poolIndex = pool.length - 1; poolIndex >= 0; poolIndex--) {
        const incoming = pool[poolIndex];
        for (let p = assignedPositions.length - 1; p >= 0; p--) {
            const otherRace = assignedPositions[p];
            const outgoing = assigned[slot][otherRace];
            const otherForbidden = new Set();
            for (let previous = 0; previous < slot; previous++) otherForbidden.add(assigned[previous][otherRace].owner);
            if (forbidden.has(outgoing.owner) || otherForbidden.has(incoming.owner)) continue;
            const correctedOtherCode =
                pairCode[laneBandsCurrent[(slot + 1) % 3][otherRace]][laneBandsCurrent[(slot + 2) % 3][otherRace]];
            const outgoingId = outgoing.team.id;
            const incomingId = incoming.team.id;
            pairExposureCounts[outgoingId * pairCellCount + correctedOtherCode]--;
            pairExposureCounts[outgoingId * pairCellCount + contextCode]++;
            pairExposureCounts[incomingId * pairCellCount + correctedOtherCode]++;
            scheduledAppearances[incomingId]++;
            assigned[slot][race] = outgoing;
            assigned[slot][otherRace] = incoming;
            pool[poolIndex] = pool.at(-1);
            pool.pop();
            assignedPositions.push(race);
            return;
        }
    }
    assert.fail(`Could not construct a distinct-owner strength-balanced block at race ${race}, slot ${slot}`);
}

function writeBalancedBlock(slotEntries, block) {
    const blockRaces = slotEntries[0].length;
    assert.ok(slotEntries.every((lane) => lane.length === blockRaces));
    const pools = Array.from({ length: 3 }, () => Array.from({ length: strengthBandCount }, () => []));
    for (let slot = 0; slot < 3; slot++) {
        for (const entry of slotEntries[slot]) pools[slot][entry.team.strengthBand].push(entry);
    }
    for (const lanes of pools) {
        for (const pool of lanes) {
            const mixed = shuffle(pool);
            pool.splice(0, pool.length, ...mixed);
        }
    }
    laneBandsCurrent = slotEntries.map((lane) => shuffle(lane.map((entry) => entry.team.strengthBand)));
    const assigned = Array.from({ length: 3 }, () => Array(blockRaces));
    for (let slot = 0; slot < 3; slot++) {
        const positions = Array.from({ length: strengthBandCount }, () => []);
        for (let race = 0; race < blockRaces; race++) positions[laneBandsCurrent[slot][race]].push(race);
        for (let band = 0; band < strengthBandCount; band++) {
            const assignedPositions = [];
            for (const race of shuffle(positions[band])) {
                const opponents = [0, 1, 2].filter((s) => s !== slot);
                const contextCode = pairCode[laneBandsCurrent[opponents[0]][race]][laneBandsCurrent[opponents[1]][race]];
                assignLanePosition({ pool: pools[slot][band], slot, race, contextCode, assigned, assignedPositions });
            }
            assert.equal(pools[slot][band].length, 0);
        }
    }
    for (let race = 0; race < blockRaces; race++) {
        const entries = [assigned[0][race], assigned[1][race], assigned[2][race]];
        const ids = entries.map((entry) => entry.owner);
        assert.equal(new Set(ids).size, 3);
        const trio = entries.map((entry) => entry.team);
        const gates = Buffer.from(shuffle([1, 2, 3, 4, 5, 6, 7, 8, 9]));
        for (let slot = 0; slot < 3; slot++) slotCounts[ids[slot]][slot]++;
        for (let r = 0; r < 9; r++) gateCounts[r][gates[r] - 1]++;
        for (let slot = 0; slot < 3; slot++) {
            const id = trio[slot].id;
            const a = trio[(slot + 1) % 3].matchmakingStrength;
            const b = trio[(slot + 2) % 3].matchmakingStrength;
            opponentStrengthSums[id] += a + b;
            opponentStrengthSquares[id] += a * a + b * b;
            opponentArchetypeCounts[id * archetypeCount + trio[(slot + 1) % 3].archetype]++;
            opponentArchetypeCounts[id * archetypeCount + trio[(slot + 2) % 3].archetype]++;
            archetypeCompletedAppearances[id]++;
        }
        insertRace.run(raceId++, ...trio.map((t) => t.id), (random() * 4294967296) | 0, courseId, setupJson, gates, block);
        if (raceId % 1_000_000 === 0) {
            db.exec('COMMIT; BEGIN');
            console.log(`Prepared ${raceId.toLocaleString()} / ${budget.toLocaleString()} backfill races`);
        }
    }
}

for (let block = 0; block < fullBlocks; block++) {
    const slots = Array.from({ length: 3 }, () => []);
    for (let slot = 0; slot < 3; slot++) {
        for (const p of populations) slots[slot].push(nextEntry(p.ownerIndex, slot));
    }
    writeBalancedBlock(slots, block);
}
if (tailRaces) {
    const ordered = legalTriples(tailOwners);
    const slots = Array.from({ length: 3 }, () => []);
    for (let i = 0; i < ordered.length; i++) slots[i % 3].push(nextEntry(ordered[i], i % 3));
    writeBalancedBlock(slots, fullBlocks);
}
assert.equal(raceId, budget);

for (const p of populations) {
    assert.equal(p.cursor, p.quota);
    assert.equal(
        p.teams.reduce((n, t) => n + t.plannedAppearances, 0),
        p.quota,
    );
    assert.ok(Math.max(...p.teams.map((t) => t.plannedAppearances)) - Math.min(...p.teams.map((t) => t.plannedAppearances)) <= 1);
    assert.ok(p.teams.every((t) => t.plannedAppearances > 0));
}
for (const t of teams) {
    assert.equal(t.plannedAppearances, t.plannedQuota);
    assert.equal(scheduledAppearances[t.id], t.plannedQuota);
    assert.equal(archetypeCompletedAppearances[t.id], t.plannedQuota);
}

function quantile(sorted, p) {
    return sorted[Math.min(sorted.length - 1, Math.floor((sorted.length - 1) * p))];
}
const fairnessRows = [];
for (const t of teams) {
    const opponentBands = Array(strengthBandCount).fill(0);
    let pairTv = 0;
    for (let code = 0; code < pairCellCount; code++) {
        const count = pairExposureCounts[t.id * pairCellCount + code];
        const [a, b] = pairMembers[code];
        opponentBands[a] += count;
        opponentBands[b] += count;
        pairTv += Math.abs(count / t.plannedQuota - pairProbabilities[code]);
    }
    const bandTv =
        opponentBands.reduce((sum, count, band) => sum + Math.abs(count / (2 * t.plannedQuota) - strengthBandWeights[band]), 0) / 2;
    let archetypeTv = 0;
    for (let archetype = 0; archetype < archetypeCount; archetype++) {
        archetypeTv += Math.abs(
            opponentArchetypeCounts[t.id * archetypeCount + archetype] / (2 * t.plannedQuota) -
                opponentArchetypeWeight(t.owner_index, archetype),
        );
    }
    archetypeTv /= 2;
    const mean = opponentStrengthSums[t.id] / (2 * t.plannedQuota);
    const variance = Math.max(0, opponentStrengthSquares[t.id] / (2 * t.plannedQuota) - mean * mean);
    fairnessRows.push({
        teamId: t.id,
        ownerIndex: t.owner_index,
        appearances: t.plannedQuota,
        bandTv,
        pairTv: pairTv / 2,
        archetypeTv,
        meanOpponentStrength: mean,
        opponentStrengthSd: Math.sqrt(variance),
    });
}
const sortedMetric = (key) => fairnessRows.map((row) => row[key]).sort((a, b) => a - b);
const bandTvs = sortedMetric('bandTv');
const pairTvs = sortedMetric('pairTv');
const archetypeTvs = sortedMetric('archetypeTv');
const meanStrengths = sortedMetric('meanOpponentStrength');
const minTeamQuota = Math.min(...teams.map((t) => t.plannedQuota));
const bandTvLimit = Math.min(1, 0.05 + strengthBandCount / (2 * minTeamQuota));
const pairTvLimit = Math.min(1, 0.12 + pairCellCount / (2 * minTeamQuota));
const matchmakingAudit = {
    policy: 'backfill-player-weighted-strength-primary-archetype-secondary-v1',
    strengthBands: strengthBandCount,
    pairCells: pairCellCount,
    strengthEvidence: strengthSources,
    bandAppearances: strengthBandAppearances,
    bandWeights: strengthBandWeights,
    bandTotalVariation: {
        p50: quantile(bandTvs, 0.5),
        p95: quantile(bandTvs, 0.95),
        p99: quantile(bandTvs, 0.99),
        max: bandTvs.at(-1),
        p95Limit: bandTvLimit,
    },
    opponentPairTotalVariation: {
        p50: quantile(pairTvs, 0.5),
        p95: quantile(pairTvs, 0.95),
        p99: quantile(pairTvs, 0.99),
        max: pairTvs.at(-1),
        p95Limit: pairTvLimit,
    },
    archetypeExposure: {
        taxonomy: 'sorted Front/Pace/Late/End/Runaway/Debuffer triples',
        archetypes: archetypeKeys.map((key, index) => ({ key, fieldWeight: globalArchetypeSlots[index] / totalTeamSlots })),
        strengthSlackAppearances: archetypeStrengthSlack,
        totalVariation: {
            p50: quantile(archetypeTvs, 0.5),
            p95: quantile(archetypeTvs, 0.95),
            p99: quantile(archetypeTvs, 0.99),
            max: archetypeTvs.at(-1),
        },
    },
    meanOpponentStrength: {
        min: meanStrengths[0],
        p05: quantile(meanStrengths, 0.05),
        p50: quantile(meanStrengths, 0.5),
        p95: quantile(meanStrengths, 0.95),
        max: meanStrengths.at(-1),
        p95MinusP05: quantile(meanStrengths, 0.95) - quantile(meanStrengths, 0.05),
    },
};
assert.ok(
    matchmakingAudit.bandTotalVariation.p95 <= bandTvLimit,
    `Opponent-band fairness p95 ${matchmakingAudit.bandTotalVariation.p95} exceeds ${bandTvLimit}`,
);
assert.ok(
    matchmakingAudit.opponentPairTotalVariation.p95 <= pairTvLimit,
    `Opponent-pair fairness p95 ${matchmakingAudit.opponentPairTotalVariation.p95} exceeds ${pairTvLimit}`,
);

const manifest = {
    schemaVersion: 1,
    stage: 'publication',
    backfill: true,
    snapshotId: stageMeta.snapshotId,
    cmId: stageMeta.cmId,
    races: budget,
    players: populations.length,
    candidateTeams: teams.length,
    selectedTeams: teams.length,
    playerAppearances: [fullBlocks * 3 + tailBase, fullBlocks * 3 + tailBase + Number(tailExtra > 0)],
    playersWithExtraAppearance: tailExtra,
    selectedTeamAppearances: [
        Math.min(...teams.map((t) => t.plannedAppearances)),
        Math.max(...teams.map((t) => t.plannedAppearances)),
    ],
    matchmaking: matchmakingAudit,
    fullBalancedBlocks: fullBlocks,
    racesPerFullBlock: populations.length,
    tailRaces,
    setup,
    courseId,
    motivation: 5,
    generatorSeed,
    screeningRaces: 0,
    sourceSha256: stageMeta.sourceSha256 ?? '',
    publication: {
        sharedAnalysisCorpus: true,
        analysisCorpus: 'owner-weighted-competitive-mixture',
        notes: 'Historical catalogue backfill re-simulated on current engine with exported win-rate priors.',
    },
};
db.prepare('INSERT INTO study_metadata VALUES(?,?)').run('manifest', JSON.stringify(manifest));
db.exec('COMMIT');
assert.equal(db.prepare('SELECT COUNT(*) AS n FROM matchups').get().n, budget);
assert.equal(db.prepare('PRAGMA foreign_key_check').all().length, 0);
assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
db.close();

writeFileSync(
    join(output, 'selection.json'),
    JSON.stringify(
        {
            policy: { version: 'catalogue-backfill-v1', mixture: 'equal total player weight, equal active team weights' },
            teams: teams.map((t) => ({
                id: t.id,
                ownerIndex: t.owner_index,
                roles: t.roles,
                ideaKey: t.ideaKey,
                selected: true,
                plannedAppearances: t.plannedAppearances,
                matchmakingStrength: t.matchmakingStrength,
                strengthSource: t.strengthSource,
                strengthBand: t.strengthBand,
            })),
        },
        null,
        2,
    ) + '\n',
);

const catalogueDb = new DatabaseSync(join(output, 'team-catalog.private.sqlite'));
catalogueDb.exec(`PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
CREATE TABLE players(owner_index INTEGER PRIMARY KEY,viewer_id TEXT NOT NULL UNIQUE);
CREATE TABLE teams(id INTEGER PRIMARY KEY,owner_index INTEGER NOT NULL REFERENCES players(owner_index),signature TEXT NOT NULL,publication_idea_key TEXT NOT NULL,roles_json TEXT NOT NULL,planned_appearances INTEGER NOT NULL,UNIQUE(owner_index,signature));
CREATE TABLE team_sources(team_id INTEGER NOT NULL REFERENCES teams(id),source_sequence INTEGER NOT NULL,collected_at TEXT NOT NULL,metadata_json TEXT NOT NULL,PRIMARY KEY(team_id,source_sequence)); BEGIN`);
const insertPlayer = catalogueDb.prepare('INSERT INTO players VALUES(?,?)');
for (const player of players) insertPlayer.run(player.ownerIndex, String(player.ownerKey));
const insertCatalogueTeam = catalogueDb.prepare('INSERT INTO teams VALUES(?,?,?,?,?,?)');
const insertCatalogueSource = catalogueDb.prepare('INSERT INTO team_sources VALUES(?,?,?,?)');
const readMetadataRow = stageDb.prepare('SELECT metadata_json FROM active_teams WHERE id=?');
for (const t of teams) {
    insertCatalogueTeam.run(t.id, t.owner_index, t.signature, t.ideaKey, JSON.stringify(t.roles), t.plannedAppearances);
    insertCatalogueSource.run(t.id, 1, collectedAt, readMetadataRow.get(t.id).metadata_json);
}
catalogueDb.exec('COMMIT');
assert.equal(catalogueDb.prepare('SELECT COUNT(*) AS n FROM teams').get().n, teams.length);
assert.equal(catalogueDb.prepare('PRAGMA foreign_key_check').all().length, 0);
assert.equal(catalogueDb.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
catalogueDb.close();
stageDb.close();

writeFileSync(
    join(output, 'schedule-verification.json'),
    JSON.stringify(
        {
            races: raceId,
            allGeneratedTriplesDistinctPlayers: true,
            playerQuotasVerified: true,
            foreignKeysValid: true,
            sqliteIntegrity: 'ok',
            slotsByPlayer: slotCounts,
            gatesByRunner: gateCounts,
            matchmaking: matchmakingAudit,
        },
        null,
        2,
    ) + '\n',
);

const submissionHash = createHash('sha256');
for await (const chunk of createReadStream(databasePath)) submissionHash.update(chunk);
manifest.sqliteSha256 = submissionHash.digest('hex');
console.log('Compressing prepared backfill publication catalogue');
await pipeline(createReadStream(databasePath), createGzip({ level: 6 }), createWriteStream(`${databasePath}.gz`));
writeFileSync(join(output, 'manifest.json'), JSON.stringify(manifest, null, 2) + '\n');
console.log(JSON.stringify({ ...manifest, databasePath, compressedPath: `${databasePath}.gz` }));
