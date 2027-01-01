
import { Type, TSchema } from '@sinclair/typebox';
import ETL, { Event, SchemaType, handler as internal, local, DataFlowType, InvocationType } from '@tak-ps/etl';
import { activeInfos, colourOf, inForce, parseCapAlert, primaryInfos, skipReason } from './cap.js';
import type { CapAlert, CapArea, CapInfo } from './cap.js';
import { certificateDaysLeft, describeSignature } from './cap-signature.js';
import { buildCapElement, parseFeedMeta } from './cap-element.js';

// NZ timezone formatters. `timeZone: 'Pacific/Auckland'` handles the NZST/NZDT
// daylight saving transition automatically - do not hardcode a +12/+13 offset.
const NZ_DATE_FORMAT = new Intl.DateTimeFormat('en-NZ', {
    timeZone: 'Pacific/Auckland',
    day: '2-digit', month: '2-digit', year: 'numeric'
});
const NZ_TIME_FORMAT = new Intl.DateTimeFormat('en-NZ', {
    timeZone: 'Pacific/Auckland',
    hour: '2-digit', minute: '2-digit', hour12: false
});
const NZ_TZ_NAME_FORMAT = new Intl.DateTimeFormat('en-NZ', {
    timeZone: 'Pacific/Auckland',
    timeZoneName: 'short'
});

/**
 * Floored relative time between `target` and `reference`, e.g. "3 hours ago"
 * or "in 2 days". Uses floor (not round) so an event doesn't jump to the next
 * unit a few seconds after crossing the boundary.
 */
function formatRelativeTime(target: Date, reference: Date): string {
    const diffMs = reference.getTime() - target.getTime();
    const isPast = diffMs >= 0;
    const absMs = Math.abs(diffMs);

    const minutes = Math.floor(absMs / (60 * 1000));
    const hours = Math.floor(absMs / (60 * 60 * 1000));
    const days = Math.floor(absMs / (24 * 60 * 60 * 1000));

    let value: number;
    let unit: string;
    if (hours < 1) {
        value = minutes;
        unit = 'minute';
    } else if (hours < 24) {
        value = hours;
        unit = 'hour';
    } else {
        value = days;
        unit = 'day';
    }

    const label = `${value} ${unit}${value === 1 ? '' : 's'}`;
    return isPast ? `${label} ago` : `in ${label}`;
}

/**
 * Formats an ISO 8601 UTC timestamp as NZ local time, human formatted:
 * `DD/MM/YYYY, HH:mm <NZST|NZDT> (<relative time>)`
 */
function formatNZLocalTime(isoString: string, reference: Date): string {
    const date = new Date(isoString);
    const datePart = NZ_DATE_FORMAT.format(date);
    const timePart = NZ_TIME_FORMAT.format(date);
    const tzPart = NZ_TZ_NAME_FORMAT.formatToParts(date)
        .find((part) => part.type === 'timeZoneName')?.value ?? '';
    const relative = formatRelativeTime(date, reference);
    return `${datePart}, ${timePart} ${tzPart} (${relative})`;
}

/**
 * Properties that make a polygon marker invisible in ATAK.
 *
 * CloudTAK (node-cot >= 14.58.0) turns a Polygon with a marker `type` into a
 * marker CoT with a `<shape><polyline>`. ATAK removes the polygon together
 * with that marker once `stale` passes, unlike a `u-d-f` drawing, which never
 * expires. The marker has no icon, so ATAK would draw an unknown-type "?" on
 * it: alpha 0 (`<color argb>`) hides that.
 *
 * Do NOT give the polygon feature an `icon`: a valid `usericon` makes ATAK move
 * the marker to another map group, which deletes the polygon it owns. The
 * icon belongs on the separate `-center` point.
 */
export const HIDDEN_MARKER_PROPERTIES = {
    'marker-color': '#808080',
    'marker-opacity': 0
} as const;

/** Fallback lifetime for an alert that carries no `expires` */
export const NO_EXPIRY_STALE_MS = 24 * 60 * 60 * 1000;

/**
 * CoT `stale` for an alert's polygon and center point. An alert without
 * `expires` would otherwise get node-cot's 20 second default, and now that the
 * polygon expires with its marker it would vanish almost immediately
 */
export function alertStale(expires: string | undefined, sent: string): string {
    if (expires) return new Date(expires).toISOString();
    return new Date(new Date(sent).getTime() + NO_EXPIRY_STALE_MS).toISOString();
}

const Environment = Type.Object({
    RSS_URL: Type.String({
        description: 'CAP-NZ RSS or Atom feed URL'
    }),
    Headers: Type.Optional(Type.Array(Type.Object({
        key: Type.String(),
        value: Type.String()
    }))),
    Timeout: Type.Number({
        default: 30000,
        description: 'Request timeout in milliseconds'
    }),
    Retries: Type.Number({
        default: 2,
        description: 'Number of retry attempts on failure'
    })
});

type SupportedGeometry = { type: 'Point'; coordinates: number[] } | { type: 'LineString'; coordinates: number[][] } | { type: 'Polygon'; coordinates: number[][][] };
export type AlertFeature = {
    id: string;
    type: 'Feature';
    properties: Record<string, unknown> & { metadata?: Record<string, unknown> };
    geometry: SupportedGeometry;
};

// The task publishes a single unnamed Output schema, which @tak-ps/etl exposes under this id.
// A submission that names it is styled by the layer's CloudTAK Field Mappings for it; one that
// does not is posted to the legacy /cot endpoint, which only applies the layer's legacy Styles
export const OUTPUT_SCHEMA_ID = 'default';

export default class Task extends ETL {
    static name = 'etl-capnz';
    static flow = [ DataFlowType.Incoming ];
    static invocation = [ InvocationType.Schedule ];

    private static readonly CATEGORY_MAP: Record<string, string> = {
        'Geo': 'Geophysical (including landslide)',
        'Met': 'Meteorological (including flood)',
        'Safety': 'General emergency and public safety',
        'Security': 'Law enforcement, military, homeland and local/private security',
        'Rescue': 'Rescue and recovery',
        'Fire': 'Fire suppression and rescue',
        'Health': 'Medical and public health',
        'Env': 'Pollution and other environmental hazards',
        'Transport': 'Public and private transportation',
        'Infra': 'Utility, telecommunication, other non-transport infrastructure',
        'CBRNE': 'Chemical, Biological, Radiological, Nuclear or High-Yield Explosive threat or attack',
        'Other': 'Other events'
    };

    private static readonly EVENT_MAP: Record<string, string> = {
        'storm': 'Storm',
        'hail': 'Hail',
        'rainfall': 'Rainfall',
        'snowfall': 'Snowfall',
        'thunderstorm': 'Thunderstorm',
        'tornado': 'Tornado',
        'tropCyclone': 'Tropical Cyclone',
        'tropStorm': 'Tropical Storm',
        'winterStorm': 'Winter Storm',
        'weather': 'Weather',
        'temperature': 'Temperature',
        'coldOutbreak': 'Cold Outbreak',
        'heatWave': 'Heat Wave',
        'frost': 'Frost',
        'windChill': 'Wind Chill',
        'wind': 'Wind',
        'avLightning': 'Airport Lightning Threat',
        'avThunder': 'Airport Thunder Threat',
        'fireWeather': 'Fire Weather',
        'flood': 'Flood',
        'flashFlood': 'Flash Flood',
        'highWater': 'High Water Level',
        'stormSurge': 'Storm Surge',
        'riverFlood': 'River Flood',
        'earthquake': 'Earthquake',
        'tsunami': 'Tsunami',
        'landTsunami': 'Land Threat Tsunami',
        'beachTsunami': 'Beach Threat Tsunami',
        'marine': 'Marine',
        'galeWind': 'Gale Wind',
        'hurricFrcWnd': 'Hurricane Force Wind',
        'iceberg': 'Iceberg',
        'largeSurf': 'Large Coastal Surf',
        'largeSwell': 'Large Swell Waves',
        'squall': 'Squall',
        'stormFrcWind': 'Storm Force Wind',
        'strongWind': 'Strong Wind',
        'waterspout': 'Waterspout',
        'snow': 'Snow'
    };

    private static readonly ICON_PREFIX = 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:';
    private static readonly DEFAULT_ICON = 'Incidents/INC.01.IndicentGeneric.Yellow.png';
    private static readonly ICON_MAP: Record<string, string> = {
        'snow': 'NaturalHazards/NH.07.Snow.png',
        'snowfall': 'NaturalHazards/NH.07.Snow.png',
        'rain': 'NaturalHazards/NH.05.HeavyRain.png',
        'rainfall': 'NaturalHazards/NH.05.HeavyRain.png',
        'wind': 'NaturalHazards/NH.04.StrongWind.png',
        'storm': 'NaturalHazards/NH.06.ElectricalStorm.png',
        'thunderstorm': 'NaturalHazards/NH.06.ElectricalStorm.png',
        'tornado': 'NaturalHazards/NH.16.Tornado.png',
        'tropCyclone': 'NaturalHazards/NH.09.TropicalCyclone.png',
        'tropStorm': 'NaturalHazards/NH.09.TropicalCyclone.png',
        'flood': 'NaturalHazards/NH.01.Flood.png',
        'flashFlood': 'NaturalHazards/NH.01.Flood.png',
        'earthquake': 'NaturalHazards/NH.24.Earthquake.png',
        'tsunami': 'NaturalHazards/NH.03.Tsunami.png',
        'marine': 'Incidents/INC.24.Marine.png',
        'fire': 'Incidents/INC.35.Fire.png',
        'fireWeather': 'Incidents/INC.37.Fire.Vegetation.png',
        'landslide': 'NaturalHazards/NH.18.Landslide.png',
        'stormSurge': 'NaturalHazards/NH.02.StormSurge.png',
        'ice': 'NaturalHazards/NH.08.Ice.png',
        'drought': 'NaturalHazards/NH.22.Drought.png',
        'biosecurity': 'NaturalHazards/NH.23.Biosecurity.png',
        'hail': 'NaturalHazards/NH.06.ElectricalStorm.png',
        'winterStorm': 'NaturalHazards/NH.07.Snow.png',
        'weather': 'Incidents/INC.38.NaturalDisaster1.Urgent.png',
        'temperature': 'Incidents/INC.38.NaturalDisaster1.Urgent.png',
        'coldOutbreak': 'NaturalHazards/NH.08.Ice.png',
        'heatWave': 'Incidents/INC.38.NaturalDisaster1.Urgent.png',
        'frost': 'NaturalHazards/NH.08.Ice.png',
        'windChill': 'NaturalHazards/NH.08.Ice.png',
        'avLightning': 'NaturalHazards/NH.06.ElectricalStorm.png',
        'avThunder': 'NaturalHazards/NH.06.ElectricalStorm.png',
        'highWater': 'NaturalHazards/NH.01.Flood.png',
        'riverFlood': 'NaturalHazards/NH.01.Flood.png',
        'landTsunami': 'NaturalHazards/NH.03.Tsunami.png',
        'beachTsunami': 'NaturalHazards/NH.03.Tsunami.png',
        'galeWind': 'NaturalHazards/NH.04.StrongWind.png',
        'hurricFrcWnd': 'NaturalHazards/NH.04.StrongWind.png',
        'iceberg': 'Incidents/INC.24.Marine.png',
        'largeSurf': 'Incidents/INC.24.Marine.png',
        'largeSwell': 'Incidents/INC.24.Marine.png',
        'squall': 'NaturalHazards/NH.04.StrongWind.png',
        'stormFrcWind': 'NaturalHazards/NH.04.StrongWind.png',
        'strongWind': 'NaturalHazards/NH.04.StrongWind.png',
        'waterspout': 'NaturalHazards/NH.16.Tornado.png'
    };

    private getCategoryDescription(categoryCode: string): string {
        return Task.CATEGORY_MAP[categoryCode] || categoryCode || 'Unknown';
    }

    private getEventDescription(eventCode: string): string {
        return Task.EVENT_MAP[eventCode] || eventCode || 'Unknown';
    }

    private getEventIcon(eventType: string, category?: string, severity?: string, headline?: string): string {
        if (category === 'Health') {
            return `${Task.ICON_PREFIX}Incidents/INC.60.GHS08.HealthHazard.png`;
        }
        if (category === 'Fire') {
            return `${Task.ICON_PREFIX}Incidents/INC.35.Fire.png`;
        }
        
        // Handle empty or undefined eventType
        if (!eventType || typeof eventType !== 'string') {
            const iconFile = Task.DEFAULT_ICON;
            return `${Task.ICON_PREFIX}${iconFile}`;
        }
        
        const normalized = eventType.toLowerCase().replace(/[\s-]+/g, '');
        const headlineNormalized = headline ? headline.toLowerCase().replace(/[\s-]+/g, '') : '';
        
        // Pattern matching for event types
        const patterns: Record<string, string> = {
            'thunderstorm|thunder': 'thunderstorm',
            'flashflood': 'flashFlood',
            'heavyrain|rainfall': 'rainfall',
            'strongwind|galewind|stormwind': 'wind',
            'winterstorm': 'winterStorm',
            'stormsurge': 'stormSurge',
            'tropicalcyclone': 'tropCyclone',
            'tropicalstorm': 'tropStorm',
            'earthquake': 'earthquake',
            'tsunami': 'tsunami',
            'tornado': 'tornado',
            'flood': 'flood',
            'snow|snowfall': 'snow',
            'hail': 'hail',
            'marine': 'marine',
            'waterspout': 'waterspout'
        };
        
        for (const [pattern, key] of Object.entries(patterns)) {
            if (pattern.split('|').some(p => normalized.includes(p) || headlineNormalized.includes(p))) {
                const iconFile = Task.ICON_MAP[key] || Task.DEFAULT_ICON;
                return `${Task.ICON_PREFIX}${iconFile}`;
            }
        }
        
        // Try direct lookup with normalized event
        const directLookup = Task.ICON_MAP[normalized] || Task.ICON_MAP[eventType.toLowerCase()];
        if (directLookup) {
            return `${Task.ICON_PREFIX}${directLookup}`;
        }
        
        // Fallback to severity-based icons for Met/Geo categories
        if (category === 'Met' || category === 'Geo') {
            if (severity === 'Severe' || severity === 'Extreme') {
                return `${Task.ICON_PREFIX}Incidents/INC.38.NaturalDisaster1.Urgent.png`;
            }
            if (severity === 'Moderate') {
                return `${Task.ICON_PREFIX}Incidents/INC.39.NaturalDisaster2.NonUrgent.png`;
            }
            if (severity === 'Minor') {
                return `${Task.ICON_PREFIX}Incidents/INC.40.NaturalDisaster3.InformationOnly.png`;
            }
        }
        
        return `${Task.ICON_PREFIX}${Task.DEFAULT_ICON}`;
    }

    private parsePolygonString(polygonStr: string): number[][][] {
        if (!polygonStr || typeof polygonStr !== 'string') {
            throw new Error('Empty or invalid polygon string');
        }
        
        const trimmed = polygonStr.trim();
        if (!trimmed) {
            throw new Error('Empty polygon string after trimming');
        }
        
        const coordPairs = trimmed.split(/\s+/);
        const points: number[][] = [];
        const invalidPairs: string[] = [];
        
        for (const pair of coordPairs) {
            if (!pair || !pair.includes(',')) {
                if (pair) invalidPairs.push(pair);
                continue;
            }
            
            const parts = pair.split(',');
            if (parts.length !== 2) {
                invalidPairs.push(pair);
                continue;
            }
            
            const [latStr, lonStr] = parts;
            if (!latStr?.trim() || !lonStr?.trim()) {
                invalidPairs.push(pair);
                continue;
            }
            
            const lat = parseFloat(latStr.trim());
            const lon = parseFloat(lonStr.trim());
            
            if (isNaN(lat) || isNaN(lon)) {
                invalidPairs.push(pair);
                continue;
            }
            
            if (lat < -90 || lat > 90 || lon < -180 || lon > 180) {
                invalidPairs.push(pair);
                continue;
            }
            
            points.push([lon, lat]); // GeoJSON uses [lon, lat]
        }
        
        if (invalidPairs.length > 0) {
            throw new Error(`Invalid coordinate pairs: ${invalidPairs.slice(0, 3).join(', ')}${invalidPairs.length > 3 ? '...' : ''}`);
        }
        
        if (points.length < 3) {
            throw new Error(`Insufficient valid points: ${points.length} (minimum 3 required)`);
        }
        
        // Ensure polygon is closed
        if (points[0][0] !== points[points.length - 1][0] || points[0][1] !== points[points.length - 1][1]) {
            points.push([...points[0]]);
        }
        
        return [points];
    }

    private parseCircleString(circleStr: string): { center: number[]; radius: number } | null {
        if (!circleStr || typeof circleStr !== 'string') {
            return null;
        }
        
        const parts = circleStr.trim().split(' ');
        if (parts.length >= 2) {
            const [latStr, lonStr] = parts[0].split(',');
            const radius = parseFloat(parts[1]);
            if (latStr && lonStr) {
                const lat = parseFloat(latStr);
                const lon = parseFloat(lonStr);
                if (!isNaN(lat) && !isNaN(lon) && !isNaN(radius) && 
                    lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180 && radius > 0) {
                    return { center: [lon, lat], radius };
                }
            }
        }
        return null;
    }

    private calculatePolygonCentroid(coordinates: number[][][]): number[] {
        const points = coordinates[0];
        if (points.length < 3) {
            return [0, 0]; // Fallback for invalid polygon
        }
        
        // Use proper geometric centroid calculation
        let area = 0;
        let cx = 0;
        let cy = 0;
        
        for (let i = 0; i < points.length - 1; i++) {
            const x0 = points[i][0];
            const y0 = points[i][1];
            const x1 = points[i + 1][0];
            const y1 = points[i + 1][1];
            
            const a = x0 * y1 - x1 * y0;
            area += a;
            cx += (x0 + x1) * a;
            cy += (y0 + y1) * a;
        }
        
        area *= 0.5;
        if (Math.abs(area) < 1e-10) {
            // Fallback to arithmetic mean for degenerate polygons
            let x = 0, y = 0;
            for (const point of points) {
                x += point[0];
                y += point[1];
            }
            return [x / points.length, y / points.length];
        }
        
        cx /= (6 * area);
        cy /= (6 * area);
        
        return [cx, cy];
    }



    private async fetchWithRetry(url: URL, headers: Record<string, string>, timeout: number, retries: number): Promise<Response> {
        for (let attempt = 0; attempt <= retries; attempt++) {
            const controller = new AbortController();
            const timeoutId = setTimeout(() => controller.abort(), timeout);
            
            try {
                const res = await fetch(url, {
                    method: 'GET',
                    headers,
                    signal: controller.signal
                });
                
                if (!res.ok) {
                    throw new Error(`HTTP ${res.status}: ${res.statusText}`);
                }
                
                return res;
            } catch (error) {
                if (attempt === retries) throw error;
                await new Promise(resolve => setTimeout(resolve, 1000 * (attempt + 1)));
            } finally {
                clearTimeout(timeoutId);
            }
        }
        throw new Error('fetchWithRetry: all retry attempts exhausted');
    }

    private isCapAlertLink(link: string): boolean {
        return link.includes('/cap/') || link.includes('alert');
    }

    private async parseFeed(feedText: string): Promise<string[]> {
        const links: string[] = [];
        
        // RSS format - use matchAll for safer execution with length limits to prevent ReDoS
        const rssMatches = feedText.matchAll(/<link>([^<]{1,1000})<\/link>/g);
        for (const match of rssMatches) {
            const link = match[1].trim();
            if (this.isCapAlertLink(link)) {
                links.push(link);
            }
        }
        
        // Atom format - use matchAll for safer execution with length limits to prevent ReDoS
        const atomMatches = feedText.matchAll(/<link[^>]+href=["']([^"']{1,1000})["'][^>]*>/g);
        for (const match of atomMatches) {
            const link = match[1].trim();
            if (this.isCapAlertLink(link)) {
                links.push(link);
            }
        }
        
        return [...new Set(links)];
    }

    async schema(
        type: SchemaType = SchemaType.Input,
        flow: DataFlowType = DataFlowType.Incoming
    ): Promise<TSchema> {
        if (flow === DataFlowType.Incoming) {
            if (type === SchemaType.Input) {
                return Environment
            } else {
                return Type.Object({})
            }
        } else {
            return Type.Object({})
        }
    }

    /**
     * Say in the log what is known of the signature, for whoever runs the task. An alert that was changed is a warning. A signing certificate
     * that has expired, or will within a month, is worth a note to the publisher, who has let one lapse before: say it once for each
     * certificate in a run, not for each alert
     */
    private logSignature(alert: CapAlert, seen: Set<string>): void {
        const { signature } = alert;
        if (signature.state === 'none') return;
        if (signature.state === 'invalid' || signature.state === 'unverified') {
            console.warn(`not ok - alert ${alert.identifier}: ${describeSignature(signature)} (${signature.reason})`);
            return;
        }
        const key = `${signature.subject}|${signature.notAfter}`;
        if (seen.has(key)) return;
        seen.add(key);
        const days = certificateDaysLeft(signature, new Date());
        const when = signature.notAfter?.slice(0, 10);
        if (days !== undefined && days < 0) {
            console.warn(`not ok - the signing certificate of ${alert.sender} (${signature.subject}) expired on ${when}, ${-days} days ago, and alerts are still signed with it, or were when ${alert.identifier} was sent`);
        } else if (days !== undefined && days <= 30) {
            console.warn(`not ok - the signing certificate of ${alert.sender} (${signature.subject}) expires on ${when}, in ${days} days`);
        } else {
            console.log(`ok - signature of ${alert.identifier} matches (${signature.subject}, valid until ${when})`);
        }
    }
    /** The remarks of an alert for a person in ATAK, who sees no tab: the text of the alert and when */
    private alertRemarks(alert: CapAlert, info: CapInfo, now: Date): string {
        const sentUTC = new Date(alert.sent).toISOString();
        const onsetUTC = info.onset ? new Date(info.onset).toISOString() : undefined;
        const expiresUTC = info.expires ? new Date(info.expires).toISOString() : undefined;
        return [
            'Description: ' + info.description,
            'Instruction: ' + info.instruction,
            'Category: ' + this.getCategoryDescription(info.categories[0] ?? ''),
            'Event: ' + this.getEventDescription(info.event),
            'Urgency: ' + (info.urgency || 'Unknown'),
            'Severity: ' + (info.severity || 'Unknown'),
            'Certainty: ' + (info.certainty || 'Unknown'),
            'Response: ' + (info.responseTypes.join(', ') || 'Unknown'),
            'Sent (NZ): ' + formatNZLocalTime(alert.sent, now),
            ...(onsetUTC ? ['Onset (NZ): ' + formatNZLocalTime(info.onset as string, now)] : []),
            ...(expiresUTC ? ['Expires (NZ): ' + formatNZLocalTime(info.expires as string, now)] : []),
            'Sent (UTC): ' + sentUTC,
            ...(onsetUTC ? ['Onset (UTC): ' + onsetUTC] : []),
            ...(expiresUTC ? ['Expires (UTC): ' + expiresUTC] : []),
            ...(alert.signature.state !== 'none' ? ['', 'Signature: ' + describeSignature(alert.signature)] : [])
        ].filter(r => r.trim()).join('\n');
    }
    /**
     * The features of one alert. Each polygon of the info blocks of the language the markers are made from is an invisible,
     * expiring polygon marker and a centre point that carries the icon. The `<cap>` element is on both, since either can be selected
     * (the polygon is the larger target on the map), and holds every info block of the alert (so every language), whichever polygon is selected.
     * An alert without a polygon is a point, at the centre of its first circle, else at the centre of New Zealand.
     */
    alertFeatures(alert: CapAlert, ctx: { infos: CapInfo[]; now: Date; feed?: { title?: string; rights?: string } }): AlertFeature[] {
        const { now } = ctx;
        const element = buildCapElement(alert, { infos: ctx.infos, feed: ctx.feed });
        const primary = primaryInfos(ctx.infos);
        const sentUTC = new Date(alert.sent).toISOString();
        const sentLocal = formatNZLocalTime(alert.sent, now);
        const common = (info: CapInfo, area: CapArea | undefined) => {
            const colour = colourOf(info);
            const onsetUTC = info.onset ? new Date(info.onset).toISOString() : undefined;
            const expiresUTC = info.expires ? new Date(info.expires).toISOString() : undefined;
            return {
                colour: colour?.hex,
                properties: {
                    callsign: info.headline || 'CAP Alert',
                    type: 'a-f-X-i',
                    time: sentUTC,
                    // The time of this run, not the onset. ATAK keeps a marker for 1.5 x (stale - start) from
                    // when it receives it, not until `stale`, and counts a negative value as zero. A start at a
                    // future onset with the short stale of a CloudTAK layer mapping greys the marker out at once.
                    // The onset stays in the remarks, the metadata and the <cap> element
                    start: now.toISOString(),
                    stale: alertStale(info.expires, alert.sent),
                    metadata: {
                        sender: alert.sender,
                        sentUTC,
                        sentLocal,
                        status: alert.status,
                        msgType: alert.msgType,
                        scope: alert.scope,
                        category: info.categories[0] ?? '',
                        event: info.event,
                        urgency: info.urgency,
                        severity: info.severity,
                        certainty: info.certainty,
                        senderName: info.senderName,
                        headline: info.headline,
                        description: info.description,
                        instruction: info.instruction,
                        responseType: info.responseTypes[0] ?? '',
                        ...(onsetUTC ? { onsetUTC, onsetLocal: formatNZLocalTime(info.onset as string, now) } : {}),
                        ...(expiresUTC ? { expiresUTC, expiresLocal: formatNZLocalTime(info.expires as string, now) } : {}),
                        web: info.web,
                        areaDesc: area?.areaDesc ?? '',
                        signature: alert.signature.state
                    },
                    remarks: this.alertRemarks(alert, info, now),
                    archived: false
                }
            };
        };
        const link = (uid: string, info: CapInfo) => info.web ? {
            links: [{ uid, relation: 'r-u', mime: 'text/html', url: info.web, remarks: 'CAP Alert Details' }]
        } : {};
        const polygons: Array<{ info: CapInfo; area: CapArea; coordinates: number[][][] }> = [];
        for (const info of primary) {
            for (const area of info.areas) {
                for (const polygon of area.polygons) {
                    try {
                        polygons.push({ info, area, coordinates: this.parsePolygonString(polygon) });
                    } catch (error) {
                        console.warn(`Invalid polygon data for alert ${alert.identifier}:`, error instanceof Error ? error.message : 'Unknown error');
                    }
                }
            }
        }
        const features: AlertFeature[] = [];
        polygons.forEach(({ info, area, coordinates }, i) => {
            const id = polygons.length > 1 ? `${alert.identifier}-${i}` : alert.identifier;
            const { colour, properties } = common(info, area);
            features.push({
                id,
                type: 'Feature',
                properties: {
                    ...properties,
                    ...HIDDEN_MARKER_PROPERTIES,
                    extensions: { cap: element },
                    ...link(id, info),
                    ...(colour ? { stroke: colour, 'stroke-opacity': 0.5, 'stroke-width': 3, 'stroke-style': 'solid', 'fill-opacity': 0.4, fill: colour } : {})
                },
                geometry: { type: 'Polygon', coordinates }
            });
            features.push({
                id: `${id}-center`,
                type: 'Feature',
                properties: {
                    ...properties,
                    icon: this.getEventIcon(info.event, info.categories[0], info.severity, info.headline),
                    metadata: { ...properties.metadata, isCenter: true },
                    extensions: { cap: element },
                    ...link(`${id}-center`, info)
                },
                geometry: { type: 'Point', coordinates: this.calculatePolygonCentroid(coordinates) }
            });
        });
        if (polygons.length > 0) return features;
        // No polygon: a point at the centre of the first circle, else at the centre of New Zealand
        const info = primary[0];
        const area = info.areas.find(a => a.circles.length > 0) ?? info.areas[0];
        const circle = area?.circles.map(c => this.parseCircleString(c)).find(c => c !== null);
        const { colour, properties } = common(info, area);
        return [{
            id: alert.identifier,
            type: 'Feature',
            properties: {
                ...properties,
                icon: this.getEventIcon(info.event, info.categories[0], info.severity, info.headline),
                extensions: { cap: element },
                ...link(alert.identifier, info),
                style: colour ? {
                    stroke: colour,
                    'stroke-opacity': 0.5019607843137255,
                    'stroke-width': 3,
                    'stroke-style': 'solid',
                    'fill-opacity': 0.5019607843137255,
                    fill: colour
                } : {}
            },
            geometry: { type: 'Point', coordinates: circle ? circle.center : [174.0, -41.0] }
        }];
    }
    async control(): Promise<void> {
        const env = await this.env(Environment);

        const headers: Record<string, string> = {};
        for (const header of env.Headers || []) {
            headers[header.key] = header.value;
        }

        // Fetch RSS/Atom feed
        const feedUrl = new URL(env.RSS_URL);
        const feedRes = await this.fetchWithRetry(feedUrl, headers, env.Timeout, env.Retries);
        const feedText = await feedRes.text();
        
        // Parse feed to get CAP alert URLs
        const alertUrls = await this.parseFeed(feedText);
        console.log(`Found ${alertUrls.length} CAP alerts in feed`);

        const feedMeta = parseFeedMeta(feedText);
        const now = new Date();
        // Read every alert first: a message that an update or a cancel names is replaced, and only the whole list says which
        const alerts: CapAlert[] = [];
        const signatures = new Set<string>();
        for (const alertUrl of alertUrls) {
            try {
                const capRes = await this.fetchWithRetry(new URL(alertUrl), headers, env.Timeout, env.Retries);
                const alert = parseCapAlert(await capRes.text(), { now });
                if (!alert) {
                    console.log(`Skipping ${alertUrl}: not a CAP alert`);
                    continue;
                }
                this.logSignature(alert, signatures);
                alerts.push(alert);
            } catch (error) {
                console.error(`Error reading CAP alert ${alertUrl}:`, error);
            }
        }
        const { current, replaced } = inForce(alerts);
        for (const alert of alerts) {
            const reason = skipReason(alert);
            if (reason) console.log(`Skipping alert ${alert.identifier}: ${reason}`);
            else if (replaced.includes(alert.identifier)) console.log(`Skipping alert ${alert.identifier}: replaced by a later message`);
        }
        const fc = {
            type: 'FeatureCollection' as const,
            features: [] as AlertFeature[]
        };
        for (const alert of current) {
            try {
                const infos = activeInfos(alert, now);
                if (infos.length === 0) {
                    console.log(`Skipping expired alert ${alert.identifier}`);
                    continue;
                }
                fc.features.push(...this.alertFeatures(alert, { infos, now, feed: feedMeta }));
            } catch (error) {
                console.error(`Error processing CAP alert ${alert.identifier}:`, error);
            }
        }
        console.log(`ok - obtained ${fc.features.length} CAP-NZ features`);
        await this.submit({ ...fc, schema: OUTPUT_SCHEMA_ID });
    }
}
await local(await Task.init(import.meta.url), import.meta.url);
export async function handler(event: Event = {}) {
    return await internal(await Task.init(import.meta.url), event);
}

