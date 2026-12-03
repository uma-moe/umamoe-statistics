// Count the same full-run build population as the skill performance corpus.
export function countSkillBuilds(builds, variants = {}, { includeForced = false } = {}) {
    const canonical = new Map(Object.entries(variants).flatMap(([id, ids]) => ids.map(variant => [variant, Number(id)])));
    const counts = {}, seen = new Set();
    const styles = { 1: 'Nige', 2: 'Senko', 3: 'Sashi', 4: 'Oikomi', 5: 'Oonige' };
    for (const build of builds) {
        if (seen.has(build.id)) continue;
        seen.add(build.id);
        const skills = build.skills.map(([id]) => id);
        if (!includeForced && (skills.includes(110071) || skills.includes(910071))) continue;
        const style = styles[build.racingStyle === 1 && skills.includes(202051) ? 5 : build.racingStyle];
        if (!style) throw new Error(`Unsupported build running style: ${build.racingStyle}`);
        for (const id of new Set(skills.map(id => canonical.get(id) ?? id))) {
            const count = counts[id] ??= { all: 0, byStyle: {} };
            count.all++;
            count.byStyle[style] = (count.byStyle[style] ?? 0) + 1;
        }
    }
    return counts;
}
