import test from 'node:test';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';

// task.ts calls Task.init() at module scope which requires an ETL environment,
// so these must be set before the dynamic import below
process.env.ETL_API = process.env.ETL_API || 'http://localhost:5001';
process.env.ETL_LAYER = process.env.ETL_LAYER || '1';
process.env.ETL_TOKEN = process.env.ETL_TOKEN || 'etl.test-token';

const { activeInfos, colourOf, inForce, isHighPriority, parseCapAlert, parseReferences, primaryInfos, skipReason } = await import('../cap.js');
const { describeSignature, verifySignature } = await import('../cap-signature.js');
const { CAP_ELEMENT_VERSION, buildCapElement, parseFeedMeta } = await import('../cap-element.js');
const { default: Task } = await import('../task.js');

const fixture = (name: string) => readFileSync(new URL(`./fixtures/${name}`, import.meta.url), 'utf8');

// Real alerts: the MetService example of its CAP Feed User Guide v1.2 (Appendix B) and the NEMA Emergency Mobile Alert of
// 30 July 2025 that NEMA released under the Official Information Act (OIA-2025/26-0064)
const METSERVICE = fixture('cap-metservice-orange.xml');
const NEMA = fixture('cap-nema-tsunami.xml');
// The MetService alert signed with a key that was made for the test and thrown away, in the way MetService signs
const SIGNED = fixture('cap-metservice-orange-signed.xml');
const TEST_CERT_SHA256 = '65:FD:7D:BF:9F:00:7D:C5:EB:62:C9:8C:2A:5E:06:FA:3A:BA:50:BD:A5:C8:7D:5E:BD:A9:2F:F3:0A:03:CE:10';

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

const alertOf = (xml: string, trusted?: Array<{ name: string; fingerprint: string }>) => {
    const alert = parseCapAlert(xml, { trusted, now: NOW });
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
    assert.equal(alert.signature.state, 'none');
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

test('the colour is the publisher\'s, else the one of the severity on the MetService scale', () => {
    assert.deepEqual(colourOf(alertOf(METSERVICE).infos[0]), { hex: '#FF8918', name: 'Orange' });
    assert.deepEqual(colourOf(alertOf(MULTI).infos[0]), { hex: '#FF0000', name: 'Red' }, 'a colour name without a hex');
    const severity = (value: string) => colourOf({ ...alertOf(synthetic()).infos[0], severity: value });
    assert.deepEqual(severity('Minor'), { hex: '#FFEB18', name: 'Yellow' });
    assert.deepEqual(severity('Moderate'), { hex: '#FF8918', name: 'Orange' });
    assert.deepEqual(severity('Severe'), { hex: '#FF181E', name: 'Red' });
    assert.deepEqual(severity('Extreme'), { hex: '#8B0000', name: 'Dark red' });
    assert.equal(severity('Unknown'), undefined);
});

test('a colour that is not a hex colour is not used', () => {
    const info = { ...alertOf(synthetic()).infos[0], parameters: [{ name: 'ColourCodeHex', value: 'red; background: url(x)' }] };
    assert.deepEqual(colourOf(info), { hex: '#FF8918', name: 'Orange' });
});

test('high priority is the CAP-NZ definition: urgent, severe and certain', () => {
    assert.equal(isHighPriority(alertOf(NEMA).infos[0]), true);
    assert.equal(isHighPriority(alertOf(METSERVICE).infos[0]), false);
    const base = alertOf(synthetic()).infos[0];
    assert.equal(isHighPriority({ ...base, urgency: 'Expected', severity: 'Extreme', certainty: 'Likely' }), true);
    for (const change of [{ urgency: 'Future' }, { severity: 'Moderate' }, { certainty: 'Possible' }]) {
        assert.equal(isHighPriority({ ...base, urgency: 'Immediate', severity: 'Severe', certainty: 'Observed', ...change }), false, JSON.stringify(change));
    }
});

test('the feed names the channel and says what it is licensed under', () => {
    const rss = `<rss version="2.0"><channel><title>Metservice Public CAP Alerts</title><link>https://www.metservice.com</link>
<copyright>Copyright Meteorological Service of New Zealand Limited, 2026. Licensed under Creative Commons BY 4.0.</copyright></channel></rss>`;
    assert.deepEqual(parseFeedMeta(rss), { title: 'Metservice Public CAP Alerts', rights: 'Copyright Meteorological Service of New Zealand Limited, 2026. Licensed under Creative Commons BY 4.0.' });
    const atom = '<feed xmlns="http://www.w3.org/2005/Atom"><title>CAP quakes</title><rights>Copyright Earth Sciences New Zealand</rights></feed>';
    assert.deepEqual(parseFeedMeta(atom), { title: 'CAP quakes', rights: 'Copyright Earth Sciences New Zealand' });
    assert.deepEqual(parseFeedMeta('<rss version="2.0"><channel><title>New Zealand Emergency Mobile Alert feed</title></channel></rss>'), { title: 'New Zealand Emergency Mobile Alert feed' });
    assert.deepEqual(parseFeedMeta('not xml at all'), {});
});

test('the element of the MetService alert has its colour, next update, chance of upgrade and what it replaces', () => {
    const alert = alertOf(METSERVICE);
    const element = buildCapElement(alert, { infos: alert.infos, feed: { title: 'Metservice Public CAP Alerts', rights: 'CC BY 4.0' } });
    assert.equal(element._attributes.version, CAP_ELEMENT_VERSION);
    assert.equal(element._attributes.identifier, alert.identifier);
    assert.equal(element._attributes.msgType, 'Update');
    assert.equal(element._attributes.sent, '2026-04-17T08:40:15.000Z');
    assert.equal(element._attributes.highPriority, false);
    assert.equal(element._attributes.signature, 'none');
    assert.equal(element._attributes.channel, 'Metservice Public CAP Alerts');
    assert.equal(element._attributes.rights, 'CC BY 4.0');
    assert.deepEqual(element.reference?.map(r => r._attributes.identifier), ['2.49.0.0.554.0.severeweather.nz.20260416215217405.9']);
    assert.equal(element.info.length, 1);
    const [info] = element.info;
    assert.equal(info._attributes.colour, '#FF8918');
    assert.equal(info._attributes.colourName, 'Orange');
    assert.equal(info._attributes.chanceOfUpgrade, 'Low');
    assert.equal(info._attributes.nextUpdate, '2026-04-17T22:00:00.000Z');
    assert.equal(info._attributes.onset, '2026-04-17T22:00:00.000Z');
    assert.equal(info._attributes.expires, '2026-04-18T17:00:00.000Z');
    assert.equal(info._attributes.responseType, 'Monitor');
    assert.equal(info.headline?._text, 'Heavy Rain Warning - Orange');
    assert.equal(info.instruction?._text, alert.infos[0].instruction, 'the instruction is passed on as written');
    assert.deepEqual(info.area?.map(a => a._attributes), [{ description: 'Taranaki north of about Eltham, also the King Country', polygons: 1, circles: 0 }]);
});

test('the element of the NEMA alert is high priority, has the whole text, and the names of its 46 zones', () => {
    const alert = alertOf(NEMA);
    const element = buildCapElement(alert, { infos: alert.infos });
    assert.equal(element._attributes.highPriority, true);
    assert.equal(element.info[0].description?._text, alert.infos[0].description, 'the text is passed on as written');
    assert.equal(element.info[0].instruction, undefined);
    assert.equal(element.info[0]._attributes.colour, '#FF181E', 'no colour is given, so the one of its severity');
    assert.equal(element.info[0]._attributes.effective, '2025-07-30T04:13:11.000Z');
    assert.equal(element.info[0]._attributes.onset, undefined);
    assert.equal(element.info[0].area?.[0]._attributes.polygons, 46);
    // The polygons are the marker's geometry. They are not sent again
    assert.ok(JSON.stringify(element).length < 8000, `${JSON.stringify(element).length} bytes`);
    assert.ok(!JSON.stringify(element).includes('-37.99447'));
});

test('the element holds every info block, each with its language and areas', () => {
    const alert = alertOf(MULTI);
    const element = buildCapElement(alert, { infos: alert.infos });
    assert.deepEqual(element.info.map(i => i._attributes.language), ['en-NZ', 'mi-NZ']);
    assert.equal(element.info[0]._attributes.category, 'Met,Safety');
    assert.equal(element.info[0]._attributes.eventCode, 'CAP-NZ:flood');
    assert.equal(element.info[0]._attributes.responseType, 'Prepare,Monitor');
    assert.equal(element.info[0].area?.length, 2);
    assert.equal(element.info[1].headline?._text, 'Te waipuke e tūmanakohia ana');
    assert.deepEqual(JSON.parse(JSON.stringify(element)), element);
});

test('a text longer than any alert has is shortened, and shorter text is not touched', () => {
    const alert = alertOf(synthetic({ info: `<info><category>Other</category><event>x</event><urgency>Past</urgency><severity>Minor</severity><certainty>Observed</certainty>
<headline>h</headline><description>${'word '.repeat(10000)}</description><area><areaDesc>a</areaDesc></area></info>` }));
    const text = buildCapElement(alert, { infos: alert.infos }).info[0].description?._text ?? '';
    assert.ok(text.length <= 20000);
    assert.ok(text.endsWith('…'));
});

// Signatures -------------------------------------------------------------------------------------------------------------------

test('an alert that is not signed says so', () => {
    assert.equal(verifySignature(METSERVICE).state, 'none');
    assert.equal(describeSignature({ state: 'none' }), 'Not signed');
});

test('a signature that matches, from a signer nobody has said to trust, proves the text was not changed and nothing else', () => {
    const result = verifySignature(SIGNED, { now: NOW });
    assert.equal(result.state, 'untrusted');
    assert.equal(result.certificateFingerprint, TEST_CERT_SHA256.replace(/:/g, '').toLowerCase());
    assert.match(result.keyFingerprint ?? '', /^[0-9a-f]{64}$/);
    assert.match(result.subject ?? '', /cap\.signer\.test\.invalid/);
    assert.equal(result.signer, undefined);
    assert.match(describeSignature(result), /signer is not confirmed/);
});

test('a signature from a signer the task trusts is verified, by the fingerprint of the certificate or of the key', () => {
    const untrusted = verifySignature(SIGNED, { now: NOW });
    for (const fingerprint of [TEST_CERT_SHA256, untrusted.certificateFingerprint?.toUpperCase() as string, untrusted.keyFingerprint as string]) {
        const result = verifySignature(SIGNED, { now: NOW, trusted: [{ name: 'Test authority', fingerprint }] });
        assert.equal(result.state, 'verified', fingerprint);
        assert.equal(result.signer, 'Test authority');
    }
    assert.equal(describeSignature(verifySignature(SIGNED, { now: NOW, trusted: [{ name: 'Test authority', fingerprint: TEST_CERT_SHA256 }] })), 'Verified, signed by Test authority');
});

test('a fingerprint that is not the signer\'s trusts nothing', () => {
    const result = verifySignature(SIGNED, { now: NOW, trusted: [{ name: 'Someone else', fingerprint: 'AA:BB:CC' }, { name: 'Empty', fingerprint: '' }] });
    assert.equal(result.state, 'untrusted');
});

test('a trusted certificate that is outside its dates is expired', () => {
    const trusted = [{ name: 'Test authority', fingerprint: TEST_CERT_SHA256 }];
    for (const now of [new Date('2028-01-01T00:00:00Z'), new Date('2026-01-01T00:00:00Z')]) {
        const result = verifySignature(SIGNED, { now, trusted });
        assert.equal(result.state, 'expired', now.toISOString());
        assert.equal(result.signer, 'Test authority');
    }
    assert.match(describeSignature({ state: 'expired', signer: 'Test authority' }), /certificate of Test authority has expired/);
});

test('an alert that was changed after it was signed does not match its signature', () => {
    const changes: Array<[string, (xml: string) => string]> = [
        ['the description', xml => xml.replace('80 to 110 mm', '8 to 11 mm')],
        ['the instruction', xml => xml.replace('Avoid low-lying areas', 'Ignore low-lying areas')],
        ['the expiry', xml => xml.replace('2026-04-19T05:00:00+12:00', '2026-04-17T05:00:00+12:00')],
        ['the identifier', xml => xml.replace('severeweather.nz.20260417084015053.11</identifier>', 'severeweather.nz.20260417084015053.12</identifier>')],
        ['the area', xml => xml.replace('Taranaki north of about Eltham', 'Somewhere else')],
        ['the status', xml => xml.replace('<status>Actual</status>', '<status>Test</status>')],
        ['the signature value', xml => xml.replace(/(<SignatureValue>)(.)/, (_m, a, b) => `${a}${b === 'A' ? 'B' : 'A'}`)],
        ['the digest', xml => xml.replace(/(<DigestValue>)(.)/, (_m, a, b) => `${a}${b === 'A' ? 'B' : 'A'}`)]
    ];
    for (const [what, change] of changes) {
        const changed = change(SIGNED);
        assert.notEqual(changed, SIGNED, `the test changes ${what}`);
        const result = verifySignature(changed, { now: NOW, trusted: [{ name: 'Test authority', fingerprint: TEST_CERT_SHA256 }] });
        assert.equal(result.state, 'invalid', what);
        assert.equal(result.signer, undefined, `${what}: a trusted signer does not make a changed alert verified`);
    }
    assert.match(describeSignature({ state: 'invalid' }), /DOES NOT MATCH/);
});

test('a signature copied onto another alert does not match it', () => {
    const signature = SIGNED.match(/<Signature[\s\S]*<\/Signature>/)?.[0] as string;
    const forged = NEMA.replace('</alert>', `${signature}</alert>`);
    assert.equal(verifySignature(forged, { now: NOW }).state, 'invalid');
});

test('a signed alert moved inside another document is not accepted', () => {
    const wrapped = `<?xml version="1.0"?><envelope>${SIGNED.replace(/^<\?xml[^>]*\?>\s*/, '')}</envelope>`;
    const result = verifySignature(wrapped, { now: NOW, trusted: [{ name: 'Test authority', fingerprint: TEST_CERT_SHA256 }] });
    assert.notEqual(result.state, 'verified');
    assert.notEqual(result.state, 'untrusted');
});

test('a second signature, or one that is not a child of the alert, is not accepted', () => {
    const signature = SIGNED.match(/<Signature[\s\S]*<\/Signature>/)?.[0] as string;
    assert.equal(verifySignature(SIGNED.replace('</alert>', `${signature}</alert>`), { now: NOW }).state, 'unverified');
    const nested = METSERVICE.replace('</info>', `${signature}</info>`);
    assert.equal(verifySignature(nested, { now: NOW }).state, 'unverified');
});

test('a signature with a weak algorithm, or one that covers a part of the alert, is not checked', () => {
    const sha1 = SIGNED.replace('xmldsig-more#rsa-sha256', 'xmldsig#rsa-sha1');
    assert.equal(verifySignature(sha1, { now: NOW }).state, 'unverified');
    assert.match(verifySignature(sha1, { now: NOW }).reason ?? '', /algorithm/);
    const weakDigest = SIGNED.replace('xmlenc#sha256', 'xmldsig#sha1');
    assert.equal(verifySignature(weakDigest, { now: NOW }).state, 'unverified');
    const part = SIGNED.replace('<Reference URI="">', '<Reference URI="#info">');
    assert.equal(verifySignature(part, { now: NOW }).state, 'unverified');
});

test('a signature that cannot be read is unverified, and nothing throws', () => {
    assert.equal(verifySignature(SIGNED.replace(/<X509Certificate>[\s\S]*<\/X509Certificate>/, ''), { now: NOW }).state, 'unverified');
    assert.equal(verifySignature(SIGNED.replace(/(<X509Certificate>)[\s\S]*(<\/X509Certificate>)/, '$1not a certificate$2'), { now: NOW }).state, 'unverified');
    assert.equal(verifySignature('<alert><broken></alert>', { now: NOW }).state, 'unverified');
    assert.equal(verifySignature('', { now: NOW }).state, 'unverified');
});

test('the signature state is on the alert and in the element', () => {
    const alert = alertOf(SIGNED, [{ name: 'Test authority', fingerprint: TEST_CERT_SHA256 }]);
    assert.equal(alert.signature.state, 'verified');
    const element = buildCapElement(alert, { infos: alert.infos });
    assert.equal(element._attributes.signature, 'verified');
    assert.equal(element._attributes.signer, 'Test authority');
    assert.equal(element._attributes.certificateFingerprint, TEST_CERT_SHA256.replace(/:/g, '').toLowerCase());
    assert.match(String(element._attributes.signerSubject), /TEST ONLY/);
});

// Features ---------------------------------------------------------------------------------------------------------------------

const featuresOf = async (xml: string, now = NOW, trusted?: Array<{ name: string; fingerprint: string }>) => {
    const task = await Task.init();
    const alert = alertOf(xml, trusted);
    return task.alertFeatures(alert, { infos: activeInfos(alert, now).length ? activeInfos(alert, now) : alert.infos, now, feed: { title: 'A feed' } });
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

test('the element is on the centre point, which can be selected, and not on the invisible polygon marker', async () => {
    const [polygon, centre] = await featuresOf(METSERVICE, new Date('2026-04-17T09:00:00Z'));
    assert.equal('extensions' in polygon.properties, false);
    const element = (centre.properties.extensions as { cap: { _attributes: Record<string, unknown> } }).cap;
    assert.equal(element._attributes.version, CAP_ELEMENT_VERSION);
    assert.equal(element._attributes.channel, 'A feed');
});

test('NEMA: 46 polygons are 92 features, each centre with the same element and the colour of the severity', async () => {
    const features = await featuresOf(NEMA, new Date('2025-07-30T05:00:00Z'));
    assert.equal(features.length, 92);
    const centres = features.filter(f => f.id.endsWith('-center'));
    assert.equal(centres.length, 46);
    assert.deepEqual(features.filter(f => f.geometry.type === 'Polygon').map(f => f.id).slice(0, 2), ['2.49.0.0.554.2.403.403-0', '2.49.0.0.554.2.403.403-1']);
    const first = JSON.stringify(centres[0].properties.extensions);
    assert.ok(centres.every(c => JSON.stringify(c.properties.extensions) === first));
    const polygon = features[0];
    assert.equal(polygon.properties.fill, '#FF181E');
    assert.equal(polygon.properties.start, '2025-07-30T04:13:11.000Z', 'with no onset, the alert is effective from its effective time');
    assert.equal(polygon.properties.stale, '2025-07-30T16:13:11.000Z');
});

test('the markers are made from the English info, and the element holds both languages', async () => {
    const features = await featuresOf(MULTI);
    // The English info has two polygons in two areas. The circle of the second area is not a marker while there are polygons
    assert.equal(features.length, 4);
    assert.ok(features.every(f => f.properties.callsign === 'Flooding expected'));
    const element = (features[1].properties.extensions as { cap: { info: Array<{ _attributes: { language: string } }> } }).cap;
    assert.deepEqual(element.info.map(i => i._attributes.language), ['en-NZ', 'mi-NZ']);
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
    assert.ok(features[0].properties.extensions);
    assert.deepEqual((features[0].properties.style as Record<string, unknown>).fill, '#FF181E');
});

test('an alert with no area geometry at all is a point in the middle of New Zealand', async () => {
    const features = await featuresOf(synthetic());
    assert.equal(features.length, 1);
    assert.deepEqual(features[0].geometry, { type: 'Point', coordinates: [174.0, -41.0] });
    assert.deepEqual(features[0].properties.style, { stroke: '#FF8918', 'stroke-opacity': 0.5019607843137255, 'stroke-width': 3, 'stroke-style': 'solid', 'fill-opacity': 0.5019607843137255, fill: '#FF8918' });
});

test('one polygon that is not valid does not take the alert\'s other polygons with it', async () => {
    const xml = synthetic({ info: `<info><category>Met</category><event>flood</event><urgency>Expected</urgency><severity>Severe</severity><certainty>Likely</certainty>
<headline>Flood</headline><description>d</description>
<area><areaDesc>a</areaDesc><polygon>-39.0,174.0 nonsense</polygon><polygon>${POLY}</polygon></area></info>` });
    const features = await featuresOf(xml);
    assert.equal(features.length, 2);
    assert.equal(features[0].id, 'synthetic.1', 'one valid polygon keeps the plain identifier');
});

test('the remarks say what is known of the signature, and no longer a certificate the task did not read', async () => {
    const features = await featuresOf(SIGNED, NOW, [{ name: 'Test authority', fingerprint: TEST_CERT_SHA256 }]);
    const remarks = String(features[1].properties.remarks);
    assert.match(remarks, /Signature: Verified, signed by Test authority/);
    assert.ok(!remarks.includes('Fingerprint:'));
    assert.ok(!remarks.includes('2025-10-23'), 'no certificate date that was made up');
    const unsigned = String((await featuresOf(METSERVICE, NOW))[1].properties.remarks);
    assert.ok(!unsigned.includes('Signature'));
    assert.match(unsigned, /^Description: Expect 80 to 110 mm of rain/);
    assert.match(unsigned, /Instruction: Action: Clear your drains/);
});

test('a changed alert is still shown, with the signature said to be wrong', async () => {
    const changed = SIGNED.replace('80 to 110 mm', '8 to 11 mm');
    const features = await featuresOf(changed, NOW);
    assert.equal(features.length, 2);
    assert.match(String(features[1].properties.remarks), /DOES NOT MATCH/);
    assert.equal((features[1].properties.metadata as Record<string, unknown>).signature, 'invalid');
    assert.equal((features[1].properties.extensions as { cap: { _attributes: Record<string, unknown> } }).cap._attributes.signature, 'invalid');
});
