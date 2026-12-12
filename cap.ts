import { XMLParser } from 'fast-xml-parser';
import { verifySignature } from './cap-signature.js';
import type { SignatureResult } from './cap-signature.js';

/**
 * Reading a CAP alert, and what is made of it for the Alert tab of cloudtak-plugin-capnz: the signature of the alert is
 * checked, the colour and the priority are worked out, and the alert becomes the `<cap>` detail element.
 *
 * A CAP-NZ alert can have several `<info>` blocks (one for each language, or for each part of an event that passes through
 * areas of different impact), several `<area>` blocks in each, several `<polygon>` and `<circle>` in each of those and any
 * number of `<parameter>` and `<eventCode>`. Publishers use these differently, so every one of them is read as a list.
 */

export interface CapNameValue {
    name: string;
    value: string;
}

export interface CapArea {
    areaDesc: string;
    polygons: string[];
    circles: string[];
}

export interface CapInfo {
    language?: string;
    categories: string[];
    event: string;
    eventCodes: CapNameValue[];
    responseTypes: string[];
    urgency: string;
    severity: string;
    certainty: string;
    effective?: string;
    onset?: string;
    expires?: string;
    senderName: string;
    headline: string;
    description: string;
    instruction: string;
    web: string;
    parameters: CapNameValue[];
    areas: CapArea[];
}

export interface CapReference {
    sender: string;
    identifier: string;
    sent: string;
}

export interface CapAlert {
    identifier: string;
    sender: string;
    sent: string;
    status: string;
    msgType: string;
    scope: string;
    references: CapReference[];
    infos: CapInfo[];
    signature: SignatureResult;
}

type Node = Record<string, unknown>;

// The elements that CAP allows more than once. A parser that does not know that returns a single one as an object and several as
// a list, and a program that reads only the object loses the rest
const REPEATED = new Set(['info', 'area', 'polygon', 'circle', 'geocode', 'parameter', 'eventCode', 'category', 'responseType', 'resource']);

function makeParser(): XMLParser {
    return new XMLParser({
        ignoreAttributes: false,
        attributeNamePrefix: '@',
        removeNSPrefix: true,
        // A tag value is text. Read as a number, an identifier such as 0120 would lose its zero
        parseTagValue: false,
        parseAttributeValue: false,
        isArray: (name) => REPEATED.has(name)
    });
}

export function isNode(value: unknown): value is Node {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** The text of an element, which the parser gives as a string, or as an object with `#text` when the element has attributes */
export function text(value: unknown): string {
    if (typeof value === 'string') return value.trim();
    if (typeof value === 'number') return String(value);
    if (isNode(value) && typeof value['#text'] === 'string') return value['#text'].trim();
    return '';
}

function list(value: unknown): unknown[] {
    if (Array.isArray(value)) return value;
    return value === undefined ? [] : [value];
}

function nameValues(value: unknown): CapNameValue[] {
    return list(value).filter(isNode).map(p => ({ name: text(p.valueName), value: text(p.value) })).filter(p => p.name);
}

function readInfo(raw: Node): CapInfo {
    return {
        language: text(raw.language) || undefined,
        categories: list(raw.category).map(text).filter(Boolean),
        event: text(raw.event),
        eventCodes: nameValues(raw.eventCode),
        responseTypes: list(raw.responseType).map(text).filter(Boolean),
        urgency: text(raw.urgency),
        severity: text(raw.severity),
        certainty: text(raw.certainty),
        effective: text(raw.effective) || undefined,
        onset: text(raw.onset) || undefined,
        expires: text(raw.expires) || undefined,
        senderName: text(raw.senderName),
        headline: text(raw.headline),
        description: text(raw.description),
        instruction: text(raw.instruction),
        web: text(raw.web),
        parameters: nameValues(raw.parameter),
        areas: list(raw.area).filter(isNode).map(a => ({
            areaDesc: text(a.areaDesc),
            polygons: list(a.polygon).map(text).filter(Boolean),
            circles: list(a.circle).map(text).filter(Boolean)
        }))
    };
}

/** `sender,identifier,sent`, as a CAP `<references>` element has them, separated by spaces when there are several */
export function parseReferences(value: string): CapReference[] {
    return value.split(/\s+/).filter(Boolean).map((entry) => {
        const [sender, identifier, sent] = entry.split(',');
        return { sender: sender ?? '', identifier: identifier ?? '', sent: sent ?? '' };
    }).filter(r => r.identifier);
}

/**
 * Read a CAP alert. Returns undefined for a document that is not one, or one without the fields CAP requires
 * (`identifier`, `sender` and `sent`, and an `<info>`).
 */
export function parseCapAlert(xml: string, opts: { now?: Date } = {}): CapAlert | undefined {
    const parsed = makeParser().parse(xml) as Node;
    const alert = parsed.alert;
    if (!isNode(alert)) return undefined;
    const identifier = text(alert.identifier);
    const sender = text(alert.sender);
    const sent = text(alert.sent);
    const infos = list(alert.info).filter(isNode).map(readInfo);
    if (!identifier || !sender || !sent || infos.length === 0) return undefined;
    return {
        identifier,
        sender,
        sent,
        status: text(alert.status),
        msgType: text(alert.msgType),
        scope: text(alert.scope),
        references: parseReferences(text(alert.references)),
        infos,
        // The certificate has to have been in date when the alert was sent, not when it is read
        signature: verifySignature(xml, { at: Number.isNaN(new Date(sent).getTime()) ? opts.now : new Date(sent) })
    };
}

/**
 * Whether an alert is shown, and if not why. Only an `Actual` alert is acted on: a `Test`, `Exercise` or `Draft` is not a
 * warning. A `Cancel` ends an earlier alert and has nothing to show itself. An `Ack` or an `Error` is not an alert.
 */
export function skipReason(alert: CapAlert): string | undefined {
    if (alert.status !== 'Actual') return `status is ${alert.status || 'missing'}, not Actual`;
    if (!['Alert', 'Update', 'Cancel'].includes(alert.msgType)) return `message type is ${alert.msgType || 'missing'}`;
    if (alert.msgType === 'Cancel') return 'cancels an earlier alert';
    return undefined;
}

/**
 * The alerts that are still in force from those the feeds listed: a message that an `Update` or a `Cancel` refers to is
 * replaced, and is dropped when it is in the same run. Those messages are the ones whose `references` name them, whether or not
 * the message that names them is itself shown.
 *
 * The TAK Server keeps the marker of a message that was shown in an earlier run until it expires. The task cannot send a
 * deletion, so a replaced alert's marker lingers until its own expiry, when a replacement has different markers.
 */
export function inForce(alerts: CapAlert[]): { current: CapAlert[]; replaced: string[] } {
    const named = new Set<string>();
    for (const alert of alerts) {
        if (alert.status !== 'Actual') continue;
        if (alert.msgType === 'Update' || alert.msgType === 'Cancel') {
            for (const reference of alert.references) named.add(reference.identifier);
        }
    }
    const current = alerts.filter(alert => skipReason(alert) === undefined && !named.has(alert.identifier));
    return { current, replaced: alerts.filter(a => named.has(a.identifier)).map(a => a.identifier) };
}

/** The infos of an alert that have not expired. An info without an `expires` does not expire */
export function activeInfos(alert: CapAlert, now: Date): CapInfo[] {
    return alert.infos.filter(info => !info.expires || !(new Date(info.expires) < now));
}

/** The infos of the language that the markers are made from: English when there is one, else the first. The others translate it */
export function primaryInfos(infos: CapInfo[]): CapInfo[] {
    const english = infos.find(i => /^en\b/i.test(i.language ?? ''));
    const language = (english ?? infos[0])?.language;
    return infos.filter(i => i.language === language);
}

const SEVERITY_COLOURS: Record<string, { hex: string; name: string }> = {
    Minor: { hex: '#FFEB18', name: 'Yellow' },
    Moderate: { hex: '#FF8918', name: 'Orange' },
    Severe: { hex: '#FF181E', name: 'Red' },
    Extreme: { hex: '#8B0000', name: 'Dark red' }
};

const COLOUR_NAMES: Record<string, string> = {
    red: '#FF0000',
    orange: '#FF8918',
    yellow: '#FFFF00',
    green: '#00FF00',
    blue: '#0000FF'
};

export function parameter(info: CapInfo, name: string): string | undefined {
    return info.parameters.find(p => p.name === name)?.value || undefined;
}

/**
 * The colour of an alert: the one the publisher gives (`ColourCodeHex`, else `ColourCode`), else the one of its CAP severity on
 * the scale MetService uses. An alert with neither has none.
 */
export function colourOf(info: CapInfo): { hex: string; name?: string } | undefined {
    const hex = parameter(info, 'ColourCodeHex');
    const name = parameter(info, 'ColourCode');
    if (hex && /^#[0-9a-f]{6}$/i.test(hex)) return { hex: hex.toUpperCase(), name };
    if (name && COLOUR_NAMES[name.toLowerCase()]) return { hex: COLOUR_NAMES[name.toLowerCase()], name };
    const bySeverity = SEVERITY_COLOURS[info.severity];
    return bySeverity ? { hex: bySeverity.hex, name: bySeverity.name } : undefined;
}

/** The CAP-NZ definition of a high-priority alert (section 4.2): immediate or expected, extreme or severe, observed or likely */
export function isHighPriority(info: CapInfo): boolean {
    return ['Immediate', 'Expected'].includes(info.urgency)
        && ['Extreme', 'Severe'].includes(info.severity)
        && ['Observed', 'Likely'].includes(info.certainty);
}
