(function (root, factory) {
    const skillsets = factory();
    if (typeof module === 'object' && module.exports) module.exports = skillsets;
    else root.WBDLSkillsets = skillsets;
})(typeof window === 'undefined' ? globalThis : window, function () {
    const descriptions = {
        cube: 'This level has cube sections that make up a large portion of its difficulty.',
        ship: 'This level has ship sections that make up a large portion of its difficulty.',
        ball: 'This level has ball sections that make up a large portion of its difficulty.',
        ufo: 'This level has UFO sections that make up a large portion of its difficulty.',
        wave: 'This level has wave sections that make up a large portion of its difficulty.',
        robot: 'This level has robot sections that make up a large portion of its difficulty.',
        spider: 'This level has spider sections that make up a large portion of its difficulty.',
        swing: 'This level has swing sections that make up a large portion of its difficulty.',
        consistency: 'This level requires steady execution across many similarly demanding sections.',
        'nerve-control': 'This level tests your consistency and ability to handle stress near the end of the level.',
        memory: 'This level requires remembering a complex path to complete, usually with several fakes, potential routes, and/or visual obscurity.',
        learny: 'This level needs a significant time investment in order to understand its complex/unintuitive gameplay.',
        duals: 'This level has duals that make up a large portion of its difficulty. Generally refers to asymmetrical duals.',
        chokepoints: 'This level contains parts with very condensed difficulty in relation to the rest of the level.',
        'high-cps': 'This level has several sections that require very fast (usually controlled) inputs.',
        timings: 'This level tests your ability to perform many very precise inputs.',
        flow: 'This level has many dynamic gameplay transitions throughout the level, forming a "smooth" and "flowy" type of gameplay.',
        overall: 'This level has no specific skillset it tests, instead drawing on multiple skillsets in smaller proportion for its difficulty.',
        gimmicky: 'This level primarily focuses on developing an experimental, unorthodox gameplay type.',
        'fast-paced': 'This level has fast-moving sections (3x or 4x speed) for the majority of the level.',
        'slow-paced': 'This level has slower-moving sections for a large part of the level.',
        long: 'This level is long in length (1–1:59 minutes).',
        medium: 'This level is medium in length (30–59 seconds).',
        xl: 'This level is extra long in length (2–2:59 minutes).',
        xxl: 'This level is above 3 minutes in length.',
        circles: 'This level features Nine Circles-style wave gameplay.',
        clicksync: 'This level has inputs that closely follow the rhythm and sounds of the music.',
        unbalanced: 'This level has a large difference in difficulty between its easier and harder sections.'
    };
    const definitions = [
        ['wave', 'Wave', 'Gamemodes'], ['medium', 'Medium', 'Length'],
        ['long', 'Long', 'Length'], ['xl', 'XL', 'Length'], ['xxl', 'XXL', 'Length'],
        ['circles', 'Circles', 'Gameplay'], ['clicksync', 'Clicksync', 'Gameplay'],
        ['fast-paced', 'Fast-Paced', 'Gameplay'], ['timings', 'Timings', 'Gameplay'],
        ['chokepoints', 'Chokepoints', 'Gameplay'], ['unbalanced', 'Unbalanced', 'Gameplay'],
        ['learny', 'Learny', 'Gameplay'], ['memory', 'Memory', 'Gameplay'],
        ['high-cps', 'High CPS', 'Gameplay'], ['gimmicky', 'Gimmicky', 'Gameplay'],
        ['flow', 'Flow', 'Gameplay'], ['slow-paced', 'Slow-Paced', 'Gameplay'],
        ['nerve-control', 'Nerve Control', 'Gameplay'], ['consistency', 'Consistency', 'Gameplay'],
        ['cube', 'Cube', 'Gamemodes'],
        ['ship', 'Ship', 'Gamemodes'], ['ball', 'Ball', 'Gamemodes'], ['ufo', 'UFO', 'Gamemodes'],
        ['robot', 'Robot', 'Gamemodes'], ['spider', 'Spider', 'Gamemodes'], ['duals', 'Duals', 'Gamemodes'],
        ['swing', 'Swing', 'Gamemodes'], ['overall', 'Overall', 'Gameplay']
    ].map(([id, label, group]) => ({ id, label, group, description: descriptions[id] }));
    const allowed = new Set(definitions.map(tag => tag.id));
    const lengths = new Set(['medium', 'long', 'xl', 'xxl']);

    function normalize(values) {
        if (!Array.isArray(values) || values.length > definitions.length
            || values.some(id => typeof id !== 'string' || !allowed.has(id))) {
            throw new Error('Choose skill sets from the available options.');
        }
        const selected = new Set(values);
        if ([...selected].filter(id => lengths.has(id)).length > 1) throw new Error('Choose at most one length tag.');
        if (selected.has('fast-paced') && selected.has('slow-paced')) throw new Error('Choose either Fast-Paced or Slow-Paced.');
        return definitions.filter(tag => selected.has(tag.id)).map(tag => tag.id);
    }

    function summarize(records, viewerId = null) {
        const latest = new Map();
        for (const record of records) {
            if (record.status !== 'accepted' || record.voter_banned || record.voter_disabled) continue;
            const userId = Number(record.user_id);
            if (!Number.isInteger(userId) || userId < 1) continue;
            const previous = latest.get(userId);
            if (!previous || Number(record.id) > Number(previous.id)) latest.set(userId, record);
        }
        const counts = new Map(definitions.map(tag => [tag.id, 0]));
        let voters = 0;
        for (const record of latest.values()) {
            const ballot = [...new Set((Array.isArray(record.skillsets) ? record.skillsets : []).filter(id => allowed.has(id)))];
            if (!ballot.length) continue;
            voters += 1;
            for (const id of ballot) counts.set(id, counts.get(id) + 1);
        }
        const tags = definitions.map((tag, index) => ({
            ...tag, votes: counts.get(tag.id),
            percentage: voters ? Math.round(100 * counts.get(tag.id) / voters) : 0,
            common: voters > 0 && counts.get(tag.id) * 2 >= voters,
            order: index
        })).filter(tag => tag.votes > 0).sort((a, b) => b.votes - a.votes || a.order - b.order);
        const common = tags.filter(tag => tag.common && tag.group !== 'Length');
        const lengthTags = tags.filter(tag => tag.group === 'Length');
        if (lengthTags[0]?.common && (!lengthTags[1] || lengthTags[0].votes > lengthTags[1].votes)) common.push(lengthTags[0]);
        common.sort((a, b) => b.votes - a.votes || a.order - b.order);
        const mine = latest.get(Number(viewerId));
        return { voters, tags, common, canVote: Boolean(mine), myVotes: mine ? mine.skillsets || [] : [], loggedIn: Boolean(viewerId) };
    }

    return { definitions, normalize, summarize };
});
