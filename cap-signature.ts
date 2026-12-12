import { X509Certificate } from 'node:crypto';
import { DOMParser } from '@xmldom/xmldom';
import { SignedXml } from 'xml-crypto';

/**
 * Checking the signature of a CAP alert. MetService signs its alerts (XML-DSig, RSA-SHA256, an enveloped signature of the whole
 * alert, with its certificate inside), and the CAP-NZ technical standard says an alert should be signed by its originator.
 *
 * This says what is true of the alert, and asks nobody to decide whom to trust. A certificate can be made by anyone, and MetService's is
 * self-signed with no published way to check it, so a match is not a claim about who signed: it says the alert is as it was signed. That
 * the alert is the publisher's comes from where it was fetched, over HTTPS from the publisher's own feed.
 *
 * MetService says its signature is a courtesy that "consumers must not reject" (its answer to an Official Information Act request about
 * a certificate that had been expired for more than six months), so the result is for the reader and never for deciding whether an alert
 * is shown.
 */

/**
 * - none: the alert is not signed
 * - valid: the signature matches the alert, and the certificate was in date when the alert was sent
 * - expired: the signature matches the alert, but the certificate was outside its dates when the alert was sent
 * - unverified: the signature could not be checked (an algorithm that is not accepted, no certificate, a signature that is not an envelope
 *   of the whole alert). Nothing says the alert was changed
 * - invalid: the signature was checked and does not match the alert. The alert was changed after it was signed, the signature was made for
 *   another alert, or the publisher made a mistake
 */
export type SignatureState = 'none' | 'valid' | 'expired' | 'unverified' | 'invalid';

export interface SignatureResult {
    state: SignatureState;
    reason?: string;
    /** The subject of the certificate, as it states it. It proves nothing, anyone can write any subject */
    subject?: string;
    notBefore?: string;
    notAfter?: string;
}

// The algorithms that are accepted. SHA-1 and MD5 are broken, and a signature that uses them proves nothing
const SIGNATURE_ALGORITHMS = new Set([
    'http://www.w3.org/2001/04/xmldsig-more#rsa-sha256',
    'http://www.w3.org/2001/04/xmldsig-more#rsa-sha512'
]);
const DIGEST_ALGORITHMS = new Set([
    'http://www.w3.org/2001/04/xmlenc#sha256',
    'http://www.w3.org/2001/04/xmlenc#sha512'
]);

/**
 * Check the signature of an alert. It never throws, and it never decides whether the alert is shown: an alert that was changed, or signed
 * oddly, is still a warning someone may need.
 *
 * Only the usual form is accepted: one signature, a child of `<alert>`, whose single reference is the whole document (`URI=""`,
 * enveloped). A signature that refers to a part of the alert by an id would leave the rest unsigned, and moving the signed part inside
 * another document is the usual way to make a forged alert look signed.
 *
 * `at` is when the certificate has to be in date: when the alert was sent, as the certificate had to be in date when the alert was signed,
 * and an alert that was signed in April does not become less signed in December.
 */
export function verifySignature(xml: string, opts: { at?: Date } = {}): SignatureResult {
    const at = opts.at ?? new Date();
    try {
        const doc = new DOMParser({ onError: () => { throw new Error('malformed XML'); } }).parseFromString(xml, 'text/xml');
        const root = doc.documentElement;
        const signatures = new SignedXml().findSignatures(doc as unknown as globalThis.Node);
        if (signatures.length === 0) return { state: 'none' };
        if (!root || root.localName !== 'alert') return { state: 'unverified', reason: 'the document is not an alert' };
        if (signatures.length > 1) return { state: 'unverified', reason: 'more than one signature' };
        const signatureNode = signatures[0];
        if ((signatureNode.parentNode as unknown) !== (root as unknown)) return { state: 'unverified', reason: 'the signature is not a direct child of the alert' };

        const certificate = SignedXml.getCertFromKeyInfo(findKeyInfo(signatureNode));
        if (!certificate) return { state: 'unverified', reason: 'the signature has no certificate' };
        const x509 = new X509Certificate(certificate);
        const known = {
            subject: x509.subject.split('\n').join(', '),
            notBefore: new Date(x509.validFrom).toISOString(),
            notAfter: new Date(x509.validTo).toISOString()
        };

        const checker = new SignedXml({ publicCert: certificate });
        checker.loadSignature(signatureNode);
        if (!checker.signatureAlgorithm || !SIGNATURE_ALGORITHMS.has(checker.signatureAlgorithm)) {
            return { state: 'unverified', reason: `signature algorithm not accepted: ${checker.signatureAlgorithm ?? 'none'}`, ...known };
        }
        const references = checker.getReferences();
        if (references.length !== 1 || references[0].uri !== '') {
            return { state: 'unverified', reason: 'the signature does not cover the whole alert', ...known };
        }
        if (!DIGEST_ALGORITHMS.has(references[0].digestAlgorithm)) {
            return { state: 'unverified', reason: `digest algorithm not accepted: ${references[0].digestAlgorithm}`, ...known };
        }

        let matches = false;
        try {
            matches = checker.checkSignature(xml);
        } catch {
            matches = false;
        }
        if (!matches) return { state: 'invalid', reason: 'the signature does not match the alert', ...known };

        if (at > new Date(x509.validTo)) return { state: 'expired', reason: 'the certificate had expired', ...known };
        if (at < new Date(x509.validFrom)) return { state: 'expired', reason: 'the certificate was not yet valid', ...known };
        return { state: 'valid', ...known };
    } catch (error) {
        return { state: 'unverified', reason: error instanceof Error ? error.message : 'the signature could not be read' };
    }
}

function findKeyInfo(signatureNode: unknown): globalThis.Node | null {
    const children = (signatureNode as { childNodes?: ArrayLike<globalThis.Node> }).childNodes;
    for (let i = 0; i < (children?.length ?? 0); i++) {
        const child = children![i] as { localName?: string } & globalThis.Node;
        if (child.localName === 'KeyInfo') return child;
    }
    return null;
}

/** What a reader is told of the signature, in a line */
export function describeSignature(signature: SignatureResult): string {
    switch (signature.state) {
        case 'valid': return 'Signature matches the alert';
        case 'expired': return `Signature matches the alert, but the certificate was out of date when it was sent${signature.notAfter ? ` (valid until ${signature.notAfter.slice(0, 10)})` : ''}`;
        case 'unverified': return 'Signature could not be checked';
        case 'invalid': return 'SIGNATURE DOES NOT MATCH: the alert may have been changed after it was issued, or the publisher made a mistake';
        default: return 'Not signed';
    }
}

/** How long a signing certificate has to run, in whole days, from `now`. Negative when it has expired. Undefined when it is not known */
export function certificateDaysLeft(signature: SignatureResult, now: Date): number | undefined {
    if (!signature.notAfter) return undefined;
    return Math.floor((new Date(signature.notAfter).getTime() - now.getTime()) / 86400000);
}
