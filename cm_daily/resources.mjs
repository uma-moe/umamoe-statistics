import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';

const DEBUFF_EFFECT_TYPES = new Set([9, 13, 21, 29, 31]);

export function resolveBundleDir(explicitDir) {
    const dir = explicitDir || process.env.CM_RESOURCES_DIR || process.env.SIMDATA_RESOURCES_DIR;
    if (!dir) {
        throw new Error('CM_RESOURCES_DIR is required');
    }
    return resolve(dir);
}

export function resourceBundleSha256(explicitDir) {
    const dir = resolveBundleDir(explicitDir);
    return createHash('sha256')
        .update(readFileSync(join(dir, 'bundle-manifest.json')))
        .digest('hex');
}

export function loadSkills(explicitDir) {
    const dir = resolveBundleDir(explicitDir);
    const simDoc = JSON.parse(readFileSync(join(dir, 'simulator_skills.json'), 'utf8'));
    const uiList = JSON.parse(readFileSync(join(dir, 'skills.json'), 'utf8'));

    const uiById = new Map();
    for (const s of uiList) {
        if (s.skill_id != null) uiById.set(Number(s.skill_id), s);
    }

    const byId = new Map();
    for (const s of simDoc.skills ?? []) {
        const id = Number(s.skill_id);
        const ui = uiById.get(id);
        const rarity = s.rarity ?? ui?.rarity ?? 0;
        const isDebuff = (s.alternatives ?? []).some(alt =>
            (alt.effects ?? []).some(
                eff => DEBUFF_EFFECT_TYPES.has(eff.effect_type) && (eff.effect_type === 13 || eff.modifier < 0),
            ),
        );
        byId.set(id, { id, rarity: Number(rarity), isDebuff });
    }
    for (const [id, ui] of uiById.entries()) {
        if (!byId.has(id)) {
            byId.set(id, { id, rarity: Number(ui.rarity ?? 0), isDebuff: false });
        }
    }
    return byId;
}

export function isDebufferRunner(runner, score, skillById) {
    const ids = (runner.skills ?? []).map(s => Number(s.skill_id));
    if (!ids.length) return false;
    const debuffCount = ids.filter(id => skillById.get(id)?.isDebuff ?? false).length;
    const ratio = debuffCount / ids.length;
    const gold = ids.filter(id => skillById.get(id)?.rarity === 2);
    return (
        ratio >= 1 / 3 ||
        (score > 0 && score <= 20444 && ratio >= 1 / 5) ||
        (ids.some(id => id === 110071 || id === 910071) &&
            gold.length > 0 &&
            gold.every(id => skillById.get(id)?.isDebuff ?? false))
    );
}
