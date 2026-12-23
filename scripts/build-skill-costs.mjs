// Node 24, from the statistics checkout:
// node scripts/build-skill-costs.mjs <Global skills.json[.gz] from umamoe-resources> [frontend checkout]
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import { registerHooks } from 'node:module';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { gunzipSync } from 'node:zlib';

const [, , input, frontend = '../umamoe-frontend'] = process.argv;
if (!input) throw new Error('Provide the Global skills.json or skills.json.gz export');

const raw = readFileSync(input);
const rows = JSON.parse(input.endsWith('.gz') ? gunzipSync(raw) : raw);
const src = pathToFileURL(resolve(frontend, 'src/lib/game-data/skills') + '/');

// Run the website's pricing and prerequisite logic without initializing its browser cache.
registerHooks({
  resolve(specifier, context, next) {
    if (specifier === '@/services/resources/resource-cache') {
      return {
        shortCircuit: true,
        url: 'data:text/javascript,export const resourceCache = { onUpdate() {} }',
      };
    }
    if (specifier === './skills' || specifier === './skill-groups') {
      return next(specifier + '.ts', context);
    }
    return next(specifier, context);
  },
});
const { normalizeSkill, resolveEncodedSkill, isEvoSkill, skillPointTotal } = await import(
  new URL('skills.ts', src)
);
const { prerequisiteSkills } = await import(new URL('skill-groups.ts', src));

const skills = new Map();
for (const row of rows) {
  const skill = normalizeSkill(row);
  assert(Number.isSafeInteger(skill.skill_id) && skill.skill_id > 0 && !skills.has(skill.skill_id));
  skills.set(skill.skill_id, skill);
}
assert(skills.get(100101111)?.evolvesFrom, 'Use the full skills export with evolution mappings');
assert(skills.get(900011)?.inherited, 'The export is missing inherited unique skills');

function purchases(id) {
  const cost = skillPointTotal(skills, [id]);
  if (cost === null) return null;
  if (cost === 0) return [];

  const { skill, inherited } = resolveEncodedSkill(skills, id);
  if (inherited) return [[Number('9' + String(skill.skill_id).slice(1)), cost]];

  const chain = [skill, ...prerequisiteSkills(skill, skills)];
  if (isEvoSkill(skill) && skill.evolvesFrom != null) chain.shift();
  const prices = chain.map((entry) => [entry.skill_id, entry.baseCost]);
  assert.equal(
    prices.reduce((sum, [, price]) => sum + price, 0),
    cost,
    'Cost mismatch for ' + id
  );
  return prices;
}

const ids = new Set(skills.keys());
for (const id of skills.keys()) {
  // The report accepts 9xxxxx as an inherited alias for a matching 1/2/3xxxxx ID.
  if (id >= 100000 && id < 400000) ids.add(900000 + (id % 100000));
}

const direct = {};
const levels = {};
for (const id of ids) {
  direct[id] = purchases(id);

  // A level suffix can make an otherwise unpriced inherited ID resolve to its base unique.
  for (let digit = 0; digit < 10; digit++) {
    const encoded = id * 10 + digit;
    if (skills.has(encoded)) continue;

    const leveled = purchases(encoded);
    if (!isDeepStrictEqual(leveled, direct[id])) levels[id] = leveled;
    break;
  }
}

const index = JSON.stringify({ direct, levels });
writeFileSync(new URL('../src/community/skill-costs.json', import.meta.url), index + '\n');
console.log('Indexed ' + skills.size + ' skills with inherited aliases');
