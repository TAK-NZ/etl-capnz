import { colourOf, isHighPriority, isNode, parameter, primaryInfos, text } from './cap.js';
import type { CapAlert, CapInfo } from './cap.js';
import { XMLParser } from 'fast-xml-parser';

type Node = Record<string, unknown>;

/**
 * What is made of an alert for the Alert tab of cloudtak-plugin-capnz: the alert as the `<cap>` detail element.
 */

// The version of the `<cap>` detail element, which cloudtak-plugin-capnz reads. Raise it when an attribute changes meaning or
// goes away, so that an older plugin says it cannot read the element instead of showing something wrong. Adding an attribute
// does not need a new version.
export const CAP_ELEMENT_VERSION = '1';

// Longest text sent for one field, in characters. Text of an alert is passed on as it is written, and this only stops a
// publisher's mistake (a document pasted into the description) from making the CoT of every marker of the alert enormous
const MAX_TEXT = 20000;

/** The details of a feed that the tab says: its name and the rights the publisher states */
export function parseFeedMeta(feed: string): { title?: string; rights?: string } {
    try {
        const parsed = new XMLParser({ ignoreAttributes: true, parseTagValue: false, removeNSPrefix: true }).parse(feed) as Node;
        const channel = isNode(parsed.rss) && isNode(parsed.rss.channel) ? parsed.rss.channel : undefined;
        const atom = isNode(parsed.feed) ? parsed.feed : undefined;
        const title = text(channel?.title ?? atom?.title);
        const rights = text(channel?.copyright ?? atom?.rights);
        return { ...(title ? { title } : {}), ...(rights ? { rights } : {}) };
    } catch {
        return {};
    }
}

type ElementAttributes = Record<string, string | number | boolean>;
type ElementText = { _attributes?: ElementAttributes; _text?: string };

export interface CapElement {
    _attributes: ElementAttributes;
    reference?: Array<{ _attributes: ElementAttributes }>;
    info: Array<{
        _attributes: ElementAttributes;
        headline?: ElementText;
        description?: ElementText;
        instruction?: ElementText;
        area?: Array<{ _attributes: ElementAttributes }>;
    }>;
}

function limit(value: string): string {
    return value.length > MAX_TEXT ? `${value.slice(0, MAX_TEXT - 1).trimEnd()}…` : value;
}

function utc(value: string | undefined): string | undefined {
    if (!value) return undefined;
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? undefined : date.toISOString();
}

/**
 * The alert as a CoT detail element, in the shape CloudTAK carries a detail element in as `properties.extensions`
 * (`_attributes` are the XML attributes, `_text` the text, a repeated child is a list). It holds every `<info>` block of the
 * alert, so that the tab can show each language, and the texts as the publisher wrote them. The remarks hold the same for a
 * person to read in ATAK, and ATAK ignores a detail element it does not know. Times are UTC, as the tab shows them in the time
 * zone of the device.
 */
export function buildCapElement(alert: CapAlert, ctx: { infos: CapInfo[]; feed?: { title?: string; rights?: string } }): CapElement {
    const primary = primaryInfos(ctx.infos)[0] ?? ctx.infos[0];
    const attributes: ElementAttributes = {
        version: CAP_ELEMENT_VERSION,
        identifier: alert.identifier,
        sender: alert.sender,
        msgType: alert.msgType,
        status: alert.status,
        sent: utc(alert.sent) ?? alert.sent,
        highPriority: primary ? isHighPriority(primary) : false,
        signature: alert.signature.state
    };
    if (alert.scope) attributes.scope = alert.scope;
    if (alert.signature.signer) attributes.signer = alert.signature.signer;
    if (alert.signature.subject) attributes.signerSubject = alert.signature.subject;
    if (alert.signature.certificateFingerprint) attributes.certificateFingerprint = alert.signature.certificateFingerprint;
    if (alert.signature.keyFingerprint) attributes.keyFingerprint = alert.signature.keyFingerprint;
    if (alert.signature.reason) attributes.signatureReason = alert.signature.reason;
    if (ctx.feed?.title) attributes.channel = ctx.feed.title;
    if (ctx.feed?.rights) attributes.rights = ctx.feed.rights;
    const element: CapElement = { _attributes: attributes, info: [] };
    if (alert.references.length) {
        element.reference = alert.references.map(r => ({
            _attributes: { sender: r.sender, identifier: r.identifier, ...(utc(r.sent) ? { sent: utc(r.sent) as string } : {}) }
        }));
    }
    for (const info of ctx.infos) {
        const a: ElementAttributes = {};
        if (info.language) a.language = info.language;
        if (info.categories.length) a.category = info.categories.join(',');
        if (info.event) a.event = info.event;
        if (info.eventCodes.length) a.eventCode = info.eventCodes.map(c => `${c.name}:${c.value}`).join(',');
        if (info.urgency) a.urgency = info.urgency;
        if (info.severity) a.severity = info.severity;
        if (info.certainty) a.certainty = info.certainty;
        if (info.responseTypes.length) a.responseType = info.responseTypes.join(',');
        for (const [key, value] of [['effective', info.effective], ['onset', info.onset], ['expires', info.expires]] as const) {
            const iso = utc(value);
            if (iso) a[key] = iso;
        }
        if (info.senderName) a.senderName = info.senderName;
        if (info.web) a.web = info.web;
        const colour = colourOf(info);
        if (colour) {
            a.colour = colour.hex;
            if (colour.name) a.colourName = colour.name;
        }
        const next = utc(parameter(info, 'NextUpdate'));
        if (next) a.nextUpdate = next;
        const upgrade = parameter(info, 'ChanceOfUpgrade');
        if (upgrade) a.chanceOfUpgrade = upgrade;
        const entry: CapElement['info'][number] = { _attributes: a };
        if (info.headline) entry.headline = { _text: limit(info.headline) };
        if (info.description) entry.description = { _text: limit(info.description) };
        if (info.instruction) entry.instruction = { _text: limit(info.instruction) };
        if (info.areas.length) {
            entry.area = info.areas.map(area => ({
                _attributes: {
                    ...(area.areaDesc ? { description: limit(area.areaDesc) } : {}),
                    polygons: area.polygons.length,
                    circles: area.circles.length
                }
            }));
        }
        element.info.push(entry);
    }
    return element;
}
