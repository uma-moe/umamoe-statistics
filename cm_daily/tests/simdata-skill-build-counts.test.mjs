import test from 'node:test';
import assert from 'node:assert/strict';
import { countSkillBuilds } from '../tools/simdata-skill-build-counts.mjs';

test('counts distinct learned builds across teams and skill variants, including non-proccing builds', () => {
    const end = { id: 'end', racingStyle: 4, skills: [[100401, 1], [900401, 1]] };
    const counts = countSkillBuilds([
        end, end,
        { id: 'other-end', racingStyle: 4, skills: [[900401, 1]] },
        { id: 'late', racingStyle: 3, skills: [[900401, 1]] },
        { id: 'forced', racingStyle: 4, skills: [[900401, 1], [910071, 1]] },
    ], { 100401: [100401, 900401] });
    assert.deepEqual(counts[100401], { all: 3, byStyle: { Oikomi: 2, Sashi: 1 } });
    assert.equal(counts[900401], undefined);
});

test('uses racing style for debuffers and separates Runaway from Front Runner', () => {
    const counts = countSkillBuilds([
        { id: 'debuffer', style: 6, racingStyle: 4, skills: [[123, 1]] },
        { id: 'runaway', racingStyle: 1, skills: [[123, 1], [202051, 1]] },
        { id: 'front', racingStyle: 1, skills: [[123, 1]] },
    ]);
    assert.deepEqual(counts[123], { all: 3, byStyle: { Oikomi: 1, Oonige: 1, Nige: 1 } });
});

test('historical corpora that included forced-proc runners retain that population', () => {
    const counts = countSkillBuilds([{ id: 'legacy', racingStyle: 4, skills: [[110071, 1], [123, 1]] }], {}, { includeForced: true });
    assert.equal(counts[123].all, 1);
    assert.equal(counts[110071].byStyle.Oikomi, 1);
});
