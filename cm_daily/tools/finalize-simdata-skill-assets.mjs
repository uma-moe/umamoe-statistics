import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdirSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { gunzipSync, gzipSync } from 'node:zlib';
import { countSkillBuilds } from './simdata-skill-build-counts.mjs';

const previewRoot = process.env.SIMDATA_PREVIEW_ROOT;
const skillRoot = process.env.SIMDATA_SKILL_ROOT;
assert(previewRoot && skillRoot, 'SIMDATA_PREVIEW_ROOT and SIMDATA_SKILL_ROOT are required');
const manifestPath = join(previewRoot, 'manifest.json');
const manifest = JSON.parse(readFileSync(manifestPath));
assert.equal(manifest.schemaVersion, 1);
assert.equal(manifest.snapshots.length, 1);
const snapshot = manifest.snapshots[0];
const destination = join(previewRoot, 'data', snapshot.snapshotId, 'skills');
mkdirSync(join(destination, 'details'), { recursive: true });

function writeJsonAtomic(path, value) {
    const temporary = `${path}.tmp-${process.pid}-${randomBytes(6).toString('hex')}`;
    try {
        writeFileSync(temporary, JSON.stringify(value, null, 2) + '\n', { flag: 'wx' });
        renameSync(temporary, path);
    } finally {
        rmSync(temporary, { force: true });
    }
}

function rewrite(source, target) {
    const value = JSON.parse(gunzipSync(readFileSync(source)));
    value.snapshotId = snapshot.snapshotId;
    writeFileSync(target, gzipSync(JSON.stringify(value), { level: 9, mtime: 0 }));
    return value;
}

const overview = rewrite(join(skillRoot, 'overview.json.gz'), join(destination, 'overview.json.gz'));
function* builds() {
    const folder = join(previewRoot, 'data', snapshot.snapshotId, 'teams');
    for (const name of readdirSync(folder).sort()) {
        if (!name.endsWith('.json.gz')) continue;
        const shard = JSON.parse(gunzipSync(readFileSync(join(folder, name))));
        for (const team of Object.values(shard.teams)) yield* team.members;
    }
}
overview.buildCounts = countSkillBuilds(builds(), overview.variants, {
    includeForced: overview.rows.some(([id]) => id === 110071 || id === 910071),
});
writeFileSync(join(destination, 'overview.json.gz'), gzipSync(JSON.stringify(overview), { level: 9, mtime: 0 }));
assert.equal(overview.races, snapshot.meta.populationRaces);
assert.equal(overview.players, snapshot.meta.populationOwners);
assert.equal(overview.schemaVersion, 2);
let details = 0;
for (const name of readdirSync(join(skillRoot, 'details'))) {
    if (!/^\d+\.json\.gz$/.test(name)) continue;
    const value = rewrite(join(skillRoot, 'details', name), join(destination, 'details', name));
    assert.equal(value.schemaVersion, overview.schemaVersion);
    assert.equal(value.courseDistance, overview.courseDistance);
    details++;
}
assert.equal(details, Object.keys(overview.allPlayerCounts).length);
snapshot.skillAnalysis = { schemaVersion: overview.schemaVersion };
writeJsonAtomic(manifestPath, manifest);
writeJsonAtomic(join(previewRoot, 'data', snapshot.snapshotId, 'snapshot.json'), snapshot);
console.log(JSON.stringify({ snapshotId: snapshot.snapshotId, skills: details, rows: overview.rows.length, races: overview.races }));
