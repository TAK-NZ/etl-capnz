import { createHash, X509Certificate } from 'node:crypto';
import { DOMParser } from '@xmldom/xmldom';
import { SignedXml } from 'xml-crypto';

/**
 * Checking the signature of a CAP alert. MetService signs its alerts (XML-DSig, RSA-SHA256, an enveloped signature of the whole
 * alert, with its certificate inside), and a CAP-NZ alert should be signed by its originator.
 */

/**
 * - none: the alert is not signed
 * - verified: the signature matches the alert, and was made with a key or certificate that the task is configured to trust,
 *   which has not expired
 * - untrusted: the signature matches the alert, but nothing says whose key it is. It proves the alert was not changed, not who
 *   made it
 * - expired: as `verified`, but the certificate is outside its dates
 * - unverified: the signature could not be checked (an algorithm that is not accepted, no certificate, a signature that is not
 *   an envelope of the whole alert). Nothing says the alert was changed
 * - invalid: the signature was checked and does not match the alert. The alert was changed after it was signed, or the
 *   signature was made for another alert
 */
export type SignatureState = 'none' | 'verified' | 'untrusted' | 'expired' | 'unverified' | 'invalid';

export interface SignatureResult {
    state: SignatureState;
    /** The name the operator gave the key that is trusted, when it is */
    signer?: string;
    /** SHA-256 of the certificate, as hex with no colons, and of its public key */
    certificateFingerprint?: string;
    keyFingerprint?: string;
    /** The subject of the certificate, as the certificate states it. It proves nothing, anyone can write any subject */
    subject?: string;
    notAfter?: string;
    reason?: string;
}

export interface TrustedSigner {
    name: string;
    /** SHA-256 of the certificate or of its public key, in hex. Colons and case do not matter */
    fingerprint: string;
}

function fingerprintHex(value: string): string {
    return value.replace(/[^0-9a-f]/gi, '').toLowerCase();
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
 * Check the signature of an alert. It never throws, and it never decides whether the alert is shown: an alert that is
 * changed or signed oddly is still a warning someone may need. It says what is known, and the Alert tab says it.
 *
 * Only the usual form is accepted: one signature, a child of `<alert>`, whose single reference is the whole document
 * (`URI=""`, enveloped). A signature that refers to a part of the alert by an id would leave the rest unsigned, and moving the
 * signed part inside another document is the usual way to make a forged alert look signed.
 */
export function verifySignature(xml: string, opts: { trusted?: TrustedSigner[]; now?: Date } = {}): SignatureResult {
    const now = opts.now ?? new Date();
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
        const keyFingerprint = createHash('sha256').update(x509.publicKey.export({ type: 'spki', format: 'der' })).digest('hex');
        const certificateFingerprint = fingerprintHex(x509.fingerprint256);
        const known = {
            certificateFingerprint,
            keyFingerprint,
            subject: x509.subject.split('\n').join(', '),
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

        const wanted = new Set([certificateFingerprint, keyFingerprint]);
        const trusted = (opts.trusted ?? []).find(t => wanted.has(fingerprintHex(t.fingerprint)));
        if (!trusted) return { state: 'untrusted', reason: 'the signer is not one the task trusts', ...known };
        const inDates = now >= new Date(x509.validFrom) && now <= new Date(x509.validTo);
        if (!inDates) return { state: 'expired', signer: trusted.name, reason: 'the certificate is outside its dates', ...known };
        return { state: 'verified', signer: trusted.name, ...known };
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
        case 'verified': return `Verified${signature.signer ? `, signed by ${signature.signer}` : ''}`;
        case 'untrusted': return 'Signature matches the alert, but the signer is not confirmed';
        case 'expired': return `Signature matches the alert, but the certificate of ${signature.signer ?? 'the signer'} has expired`;
        case 'unverified': return 'Signature could not be checked';
        case 'invalid': return 'SIGNATURE DOES NOT MATCH: the alert may have been changed after it was issued';
        default: return 'Not signed';
    }
}
