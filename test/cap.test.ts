import test from 'node:test';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';

// task.ts calls Task.init() at module scope which requires an ETL environment,
// so these must be set before the dynamic import below
process.env.ETL_API = process.env.ETL_API || 'http://localhost:5001';
process.env.ETL_LAYER = process.env.ETL_LAYER || '1';
process.env.ETL_TOKEN = process.env.ETL_TOKEN || 'etl.test-token';

const { activeInfos, colourOf, inForce, parseCapAlert, parseReferences, primaryInfos, skipReason } = await import('../cap.js');
const { default: Task } = await import('../task.js');

const fixture = (name: string) => readFileSync(new URL(`./fixtures/${name}`, import.meta.url), 'utf8');

// Real alerts: the MetService example of its CAP Feed User Guide v1.2 (Appendix B) and the NEMA Emergency Mobile Alert of
// 30 July 2025 that NEMA released under the Official Information Act (OIA-2025/26-0064)
const METSERVICE = fixture('cap-metservice-orange.xml');
const NEMA = fixture('cap-nema-tsunami.xml');

// 2026-12-12 09:00 NZDT, inside the validity of the test certificate (12 Dec 2026 to 12 Dec 2027) and a day into it
const NOW = new Date('2026-12-13T08:00:00Z');

// A synthetic alert, since there is no real one to show the cases that the real ones do not have. `info` blocks and `extra` are XML
function synthetic(opts: { id?: string; status?: string; msgType?: string; references?: string; info?: string; sent?: string } = {}): string {
    return `<?xml version="1.0" encoding="UTF-8"?>
<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2">
<identifier>${opts.id ?? 'synthetic.1'}</identifier>
<sender>alerts@example.invalid</sender>
<sent>${opts.sent ?? '2026-12-12T16:40:00+13:00'}</sent>
<status>${opts.status ?? 'Actual'}</status>
<msgType>${opts.msgType ?? 'Alert'}</msgType>
<scope>Public</scope>
${opts.references ? `<references>${opts.references}</references>` : ''}
${opts.info ?? `<info>
<category>Transport</category><event>Road closure</event><urgency>Expected</urgency><severity>Moderate</severity><certainty>Observed</certainty>
<senderName>Example CDEM Group</senderName><headline>Desert Road closed</headline><description>The Desert Road is closed.</description>
<area><areaDesc>Desert Road, between Waiouru and Turangi</areaDesc></area>
</info>`}
</alert>`;
}

const POLY = '-39.0,174.0 -39.0,175.0 -40.0,175.0 -40.0,174.0 -39.0,174.0';
const MULTI = synthetic({
    id: 'synthetic.multi',
    info: `<info><language>en-NZ</language><category>Met</category><category>Safety</category><event>Flood</event>
<eventCode><valueName>CAP-NZ</valueName><value>flood</value></eventCode>
<responseType>Prepare</responseType><responseType>Monitor</responseType>
<urgency>Expected</urgency><severity>Severe</severity><certainty>Likely</certainty>
<senderName>Example CDEM Group</senderName><headline>Flooding expected</headline><description>Rivers will rise.</description>
<instruction>Move to higher ground.</instruction>
<parameter><valueName>ColourCode</valueName><value>Red</value></parameter><parameter><valueName>NextUpdate</valueName><value>2026-12-13T09:00:00+13:00</value></parameter>
<area><areaDesc>Northern valley</areaDesc><polygon>${POLY}</polygon></area>
<area><areaDesc>Southern coast</areaDesc><polygon>-41.0,174.0 -41.0,175.0 -42.0,175.0 -42.0,174.0 -41.0,174.0</polygon><circle>-43.5,172.5 5</circle></area>
</info>
<info><language>mi-NZ</language><category>Met</category><event>Waipuke</event><urgency>Expected</urgency><severity>Severe</severity><certainty>Likely</certainty>
<senderName>Example CDEM Group</senderName><headline>Te waipuke e tūmanakohia ana</headline><description>Ka piki ngā awa.</description>
<area><areaDesc>Te raki</areaDesc><polygon>${POLY}</polygon></area>
</info>`
});

const alertOf = (xml: string) => {
    const alert = parseCapAlert(xml);
    assert.ok(alert, 'is an alert');
    return alert;
};

test('MetService: the alert is read with its parameters, reference, area and polygon', () => {
    const alert = alertOf(METSERVICE);
    assert.equal(alert.identifier, '2.49.0.0.554.0.severeweather.nz.20260417084015053.11');
    assert.equal(alert.sender, 'https://www.metservice.com');
    assert.equal(alert.msgType, 'Update');
    assert.equal(alert.status, 'Actual');
    assert.deepEqual(alert.references, [{
        sender: 'https://www.metservice.com',
        identifier: '2.49.0.0.554.0.severeweather.nz.20260416215217405.9',
        sent: '2026-04-17T09:52:17+12:00'
    }]);
    assert.equal(alert.infos.length, 1);
    const [info] = alert.infos;
    assert.equal(info.event, 'rain');
    assert.deepEqual([info.urgency, info.severity, info.certainty], ['Future', 'Moderate', 'Likely']);
    assert.deepEqual(info.responseTypes, ['Monitor']);
    assert.equal(info.headline, 'Heavy Rain Warning - Orange');
    assert.match(info.instruction, /^Action: Clear your drains/);
    assert.equal(info.parameters.find(p => p.name === 'ChanceOfUpgrade')?.value, 'Low');
    assert.equal(info.areas.length, 1);
    assert.equal(info.areas[0].areaDesc, 'Taranaki north of about Eltham, also the King Country');
    assert.equal(info.areas[0].polygons.length, 1);
    assert.equal(info.areas[0].polygons[0].split(' ').length, 248);
});

test('NEMA: an Emergency Mobile Alert has no onset, no instruction and one area of 46 polygons', () => {
    const alert = alertOf(NEMA);
    assert.equal(alert.sender, 'emergency.management@nema.govt.nz');
    const [info] = alert.infos;
    assert.equal(info.language, 'en-US');
    assert.equal(info.event, 'Alert', 'a generic event, not a CAP-NZ one');
    assert.equal(info.onset, undefined);
    assert.equal(info.effective, '2025-07-30T04:13:11-00:00');
    assert.equal(info.instruction, '');
    assert.equal(info.areas.length, 1);
    assert.equal(info.areas[0].polygons.length, 46);
    assert.equal(info.areas[0].areaDesc.split(';').length, 46);
    assert.ok(info.areas[0].areaDesc.startsWith('TS01: North Cape; TS02: Whangarei'));
    assert.ok(info.description.startsWith('TSUNAMI ADVISORY: Strong and unusual currents'));
});

test('several info blocks, areas, categories, parameters and codes are all read', () => {
    const alert = alertOf(MULTI);
    assert.deepEqual(alert.infos.map(i => i.language), ['en-NZ', 'mi-NZ']);
    const [en, mi] = alert.infos;
    assert.deepEqual(en.categories, ['Met', 'Safety']);
    assert.deepEqual(en.responseTypes, ['Prepare', 'Monitor']);
    assert.deepEqual(en.eventCodes, [{ name: 'CAP-NZ', value: 'flood' }]);
    assert.equal(en.areas.length, 2);
    assert.deepEqual(en.areas.map(a => a.areaDesc), ['Northern valley', 'Southern coast']);
    assert.equal(en.areas[1].circles.length, 1);
    assert.equal(mi.headline, 'Te waipuke e tūmanakohia ana');
    assert.equal(mi.description, 'Ka piki ngā awa.');
});

test('an identifier keeps its leading zeros, and text is not turned into a number', () => {
    const alert = alertOf(synthetic({ id: '0120' }));
    assert.equal(alert.identifier, '0120');
});

test('something that is not an alert, or lacks what CAP requires, is not read', () => {
    assert.equal(parseCapAlert('<html><body>nope</body></html>'), undefined);
    assert.equal(parseCapAlert(''), undefined);
    assert.equal(parseCapAlert(synthetic({ id: '' })), undefined);
    assert.equal(parseCapAlert(synthetic({ info: '' })), undefined);
});

test('references are read, several to a message', () => {
    assert.deepEqual(parseReferences('a@x,id.1,2026-01-01T00:00:00Z b@y,id.2,2026-01-02T00:00:00Z'), [
        { sender: 'a@x', identifier: 'id.1', sent: '2026-01-01T00:00:00Z' },
        { sender: 'b@y', identifier: 'id.2', sent: '2026-01-02T00:00:00Z' }
    ]);
    assert.deepEqual(parseReferences(''), []);
});

test('only an Actual alert is shown, and a Cancel has nothing to show', () => {
    for (const status of ['Test', 'Exercise', 'Draft', 'System', '']) {
        assert.match(skipReason(alertOf(synthetic({ status }))) ?? '', /status is/, status);
    }
    assert.equal(skipReason(alertOf(synthetic())), undefined);
    assert.equal(skipReason(alertOf(synthetic({ msgType: 'Update' }))), undefined);
    assert.equal(skipReason(alertOf(synthetic({ msgType: 'Cancel' }))), 'cancels an earlier alert');
    assert.match(skipReason(alertOf(synthetic({ msgType: 'Ack' }))) ?? '', /message type/);
});

test('an update replaces the alert it names, and a cancel ends it', () => {
    const first = alertOf(synthetic({ id: 'a.1' }));
    const update = alertOf(synthetic({ id: 'a.2', msgType: 'Update', references: 'alerts@example.invalid,a.1,2026-12-12T16:40:00+13:00' }));
    const cancel = alertOf(synthetic({ id: 'a.3', msgType: 'Cancel', references: 'alerts@example.invalid,a.2,2026-12-12T17:00:00+13:00' }));
    const other = alertOf(synthetic({ id: 'b.1' }));
    assert.deepEqual(inForce([first, update, other]).current.map(a => a.identifier), ['a.2', 'b.1']);
    assert.deepEqual(inForce([first, update, other]).replaced, ['a.1']);
    // The cancel ends the update, which ended the first
    assert.deepEqual(inForce([first, update, cancel, other]).current.map(a => a.identifier), ['b.1']);
    assert.deepEqual(inForce([cancel, first]).current.map(a => a.identifier), ['a.1'], 'a cancel that names something else leaves it');
});

test('a message that is not Actual does not replace an alert', () => {
    const real = alertOf(synthetic({ id: 'a.1' }));
    const testUpdate = alertOf(synthetic({ id: 'a.2', status: 'Test', msgType: 'Update', references: 'alerts@example.invalid,a.1,2026-12-12T16:40:00+13:00' }));
    assert.deepEqual(inForce([real, testUpdate]).current.map(a => a.identifier), ['a.1']);
});

test('an info that has expired is not shown, one that has no end is', () => {
    const alert = alertOf(MULTI.replace('<language>mi-NZ</language>', '<language>mi-NZ</language><expires>2026-12-01T00:00:00+13:00</expires>'));
    assert.deepEqual(activeInfos(alert, NOW).map(i => i.language), ['en-NZ']);
    assert.equal(activeInfos(alertOf(NEMA), NOW).length, 0, 'the NEMA alert of July 2025 has expired');
    assert.equal(activeInfos(alertOf(synthetic()), NOW).length, 1);
});

test('the markers are made from the English info, else the first, and the others translate it', () => {
    const [en, mi] = alertOf(MULTI).infos;
    assert.deepEqual(primaryInfos([mi, en]), [en]);
    assert.deepEqual(primaryInfos([mi]), [mi]);
    assert.deepEqual(primaryInfos([]), []);
});

test('the colour is the publisher\'s: the hex, else the name of it, and none when there is neither', () => {
    assert.deepEqual(colourOf(alertOf(METSERVICE).infos[0]), { hex: '#FF8918', name: 'Orange' });
    assert.deepEqual(colourOf(alertOf(MULTI).infos[0]), { hex: '#FF0000', name: 'Red' }, 'a colour name without a hex');
    assert.equal(colourOf(alertOf(NEMA).infos[0]), undefined, 'NEMA gives none');
});
test('a colour that is not a hex colour is not used', () => {
    const info = { ...alertOf(synthetic()).infos[0], parameters: [{ name: 'ColourCodeHex', value: 'red; background: url(x)' }] };
    assert.equal(colourOf(info), undefined);
});

// Features ---------------------------------------------------------------------------------------------------------------------

const featuresOf = async (xml: string, now = NOW) => {
    const task = await Task.init();
    const alert = alertOf(xml);
    return task.alertFeatures(alert, { infos: activeInfos(alert, now).length ? activeInfos(alert, now) : alert.infos, now });
};

test('MetService: a polygon marker and a centre point, styled in the alert\'s colour', async () => {
    const features = await featuresOf(METSERVICE, new Date('2026-04-17T09:00:00Z'));
    assert.equal(features.length, 2);
    const [polygon, centre] = features;
    assert.equal(polygon.id, '2.49.0.0.554.0.severeweather.nz.20260417084015053.11');
    assert.equal(centre.id, `${polygon.id}-center`);
    assert.equal(polygon.geometry.type, 'Polygon');
    assert.equal(centre.geometry.type, 'Point');
    assert.equal(polygon.properties.callsign, 'Heavy Rain Warning - Orange');
    assert.equal(polygon.properties['marker-opacity'], 0, 'the polygon marker is invisible');
    assert.equal(polygon.properties.icon, undefined, 'a polygon marker with an icon would be moved to another group by ATAK');
    assert.equal(polygon.properties.fill, '#FF8918');
    assert.equal(polygon.properties.stale, '2026-04-18T17:00:00.000Z');
    assert.equal(polygon.properties.start, '2026-04-17T22:00:00.000Z', 'the alert starts at its onset');
    assert.match(String(centre.properties.icon), /HeavyRain/);
    assert.deepEqual(centre.properties.links, [{ uid: centre.id, relation: 'r-u', mime: 'text/html', url: 'https://metservice.com/warnings/home', remarks: 'CAP Alert Details' }]);
});

test('NEMA: 46 polygons are 92 features, each with a centre point', async () => {
    const features = await featuresOf(NEMA, new Date('2025-07-30T05:00:00Z'));
    assert.equal(features.length, 92);
    const centres = features.filter(f => f.id.endsWith('-center'));
    assert.equal(centres.length, 46);
    assert.deepEqual(features.filter(f => f.geometry.type === 'Polygon').map(f => f.id).slice(0, 2), ['2.49.0.0.554.2.403.403-0', '2.49.0.0.554.2.403.403-1']);
    const polygon = features[0];
    assert.equal(polygon.properties.fill, undefined, 'NEMA gives no colour');
    assert.equal(polygon.properties.start, '2025-07-30T04:13:11.000Z', 'with no onset, the alert is effective from its effective time');
    assert.equal(polygon.properties.stale, '2025-07-30T16:13:11.000Z');
});

test('the markers are made from the English info', async () => {
    const features = await featuresOf(MULTI);
    // The English info has two polygons in two areas. The circle of the second area is not a marker while there are polygons
    assert.equal(features.length, 4);
    assert.ok(features.every(f => f.properties.callsign === 'Flooding expected'));
    assert.equal(features[0].properties.fill, '#FF0000');
});
test('an alert with no polygon is a point at the centre of its circle, and has an end', async () => {
    const xml = synthetic({ info: `<info><category>Met</category><event>wind</event><urgency>Expected</urgency><severity>Severe</severity><certainty>Likely</certainty>
<headline>Wind</headline><description>d</description><area><areaDesc>Near Dunedin</areaDesc><circle>-45.87,170.5 10.0</circle></area></info>` });
    const features = await featuresOf(xml);
    assert.equal(features.length, 1);
    assert.equal(features[0].id, 'synthetic.1');
    assert.deepEqual(features[0].geometry, { type: 'Point', coordinates: [170.5, -45.87] });
    assert.equal(features[0].properties.stale, '2026-12-13T03:40:00.000Z', 'no expiry: a day after it was sent (16:40 NZDT on the 12th), not node-cot\'s 20 seconds');
    assert.deepEqual(features[0].properties.style, {}, 'no colour is given');
});

test('an alert with no area geometry at all is a point in the middle of New Zealand', async () => {
    const features = await featuresOf(synthetic());
    assert.equal(features.length, 1);
    assert.deepEqual(features[0].geometry, { type: 'Point', coordinates: [174.0, -41.0] });
    assert.deepEqual(features[0].properties.style, {});
});

test('one polygon that is not valid does not take the alert\'s other polygons with it', async () => {
    const xml = synthetic({ info: `<info><category>Met</category><event>flood</event><urgency>Expected</urgency><severity>Severe</severity><certainty>Likely</certainty>
<headline>Flood</headline><description>d</description>
<area><areaDesc>a</areaDesc><polygon>-39.0,174.0 nonsense</polygon><polygon>${POLY}</polygon></area></info>` });
    const features = await featuresOf(xml);
    assert.equal(features.length, 2);
    assert.equal(features[0].id, 'synthetic.1', 'one valid polygon keeps the plain identifier');
});

test('the remarks give the text of the alert, and when', async () => {
    const remarks = String((await featuresOf(METSERVICE, NOW))[1].properties.remarks);
    assert.match(remarks, /^Description: Expect 80 to 110 mm of rain/);
    assert.match(remarks, /Instruction: Action: Clear your drains/);
    assert.match(remarks, /Urgency: Future/);
    assert.ok(!remarks.includes('Signature'));
});
