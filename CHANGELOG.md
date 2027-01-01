# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History
### v1.5.3

- :bug: An alert whose onset is still to come is no longer greyed out in ATAK. The CoT `start` of its markers was the onset. ATAK keeps a marker for 1.5 x (`stale` - `start`) from when it receives it, and a CloudTAK layer mapping with a short `stale` (120 seconds on the Demo layer) put `stale` before `start`, which counts as zero. `start` is now the time of the run. The onset is still in the remarks, the metadata and the `<cap>` element
- :arrow_up: Update `@tak-ps/node-cot` from 14.69.0 to 14.72.0, and transitive dependencies within their ranges (`npm update`). TypeScript stays on 6.x. `npm audit` and `npm audit --omit=dev` report 0 vulnerabilities
- :pencil2: Update the licence notice in the README

### v1.5.2
- :arrow_up: Update `@tak-ps/node-cot` from 14.65.1 to 14.69.0 (a direct dependency, `^14.69.0`)
- :arrow_up: Update `@tak-ps/etl` to ^11.6.0, `fast-xml-parser` to ^5.12.2, `tsx` to ^4.23.18 and `typescript-eslint` to ^8.79.0, and `minimatch` within its range to clear an advisory. TypeScript stays on 6.x, because `typescript-eslint` supports `<6.1.0`. `npm audit` and `npm audit --omit=dev` report 0 vulnerabilities
- :rocket: The Docker image is built on `nodejs:26` (was 24), and the Lint and Deploy workflows run Node 26 (was 22), as etl-aprs does
### v1.5.1
- :bug: Add the `<cap>` element to the polygon marker of an alert as well as to its centre point. The element was on the centre point only, so the Alert tab of [cloudtak-plugin-capnz](https://github.com/TAK-NZ/cloudtak-plugin-capnz) showed when the small icon was selected but not when the polygon was, which is the larger target on the map and showed only Details and Debug. The polygon is still an invisible, expiring marker and unchanged otherwise. Each polygon of an alert now carries a copy of the element (an alert with 46 polygons sends 46 more), and ATAK ignores it. A polygon gets the tab on the next run, which replaces the markers
- :white_check_mark: The tests that the polygon has no element now check that the polygon and the centre point both carry it
- :arrow_up: Update transitive dependencies within their ranges (`npm update`). `npm audit` reports 0 vulnerabilities
### v1.5.0
- :bug: Read every `<info>`, `<area>`, `<polygon>`, `<circle>`, `<parameter>`, `<eventCode>` and `<category>` of an alert. The task read one `<info>` and one `<area>` as an object, but the XML parser returns a list when a block is repeated, so an alert with an English and a Māori `<info>` (the CAP-NZ technical standard recommends it), or with several areas, lost its category, its text, its times and its area. The markers are made from the English `<info>`, or the first when there is none, and every polygon of every area of it is a marker
- :bug: Only an alert whose `<status>` is `Actual` is shown. A `Test`, `Exercise` or `Draft` is not a warning, and MetService's CAP Feed User Guide says to ignore them
- :bug: An `Update` or a `Cancel` ends the message that its `<references>` name: that message is not shown when both are in the feed, and a `Cancel` is not shown itself. The task cannot send a deletion, so a marker that an earlier run put on the TAK Server stays until its own expiry
- :bug: An alert that has no polygon and no `expires` now expires 24 hours after it was sent. The point that stands for it had no `stale`, so node-cot's default of 20 seconds applied
- :bug: A polygon that is not valid no longer takes the alert's other polygons with it. The first one that failed stopped the alert, and left the markers of the polygons before it
- :bug: An alert with several `<info>` blocks expires per block. A block with an `expires` in the past is not shown, and one without an `expires` is
- :rocket: The three copies of the code that made a marker (polygon, circle, point) are one. The features are as they were
- :rocket: The remarks no longer have the "Digital Signature" lines. They came from reading the certificate by patterns and, when that failed, from values written into the task (the name MetService, valid until 2025-10-23), and nothing was checked
- :tada: Check the signature of an alert (`cap-signature.ts`). MetService signs its alerts with XML-DSig (RSA-SHA256, an enveloped signature of the whole alert, its certificate inside), and the CAP-NZ technical standard says an alert should be signed by its originator. The result is one of `none`, `valid` (the signature matches the alert, and the certificate was in date when the alert was sent), `expired` (it matches, but the certificate was out of date when the alert was sent), `unverified` (it could not be checked) and `invalid` (it does not match). It is in the log, in the remarks (`Signature: ...`), in `metadata.signature` and in the `cap` element. It was checked against 28 alerts that MetService still serves or that the Internet Archive holds, from 2019 to 2026, signed with seven certificates and six different keys, none of which it rejected, and every fixture of MetService is one of them
- :tada: **The signature never decides whether an alert is shown.** MetService says its signature is a courtesy that "consumers must not reject" (its answer to an Official Information Act request in 2022, when its certificate had been expired for more than six months without anyone noticing), and an alert that was changed, or signed in a way that cannot be checked, may still be a warning that someone needs. Only RSA-SHA256 and RSA-SHA512 with a SHA-256 or SHA-512 digest are checked, and only the usual form: one signature, a child of `<alert>`, whose one reference is the whole document (`URI=""`). A signature on a part of the alert, or one moved with the alert inside another document, is the way to make a forged alert look signed, so it is `unverified`
- :tada: **Nothing is trusted, so nothing has to be looked after.** A certificate can be made by anyone, and MetService's is self-signed and renewed every year with no published way to check it, so a match says the alert is as it was signed and not who signed it. That the alert is the publisher's comes from where it was fetched: over HTTPS from the publisher's own feed. There is no setting, and nothing to confirm when a certificate is renewed. This matters: every time MetService has renewed its **self-signed** certificate (October 2022, 2023, 2024 and 2025) it has used a **new key**. It kept a key once, across two renewals of the certificate that a public authority (Sectigo) issued it in 2020 and 2021, so a key that was trusted would have needed a person to add the next one every October, and a certificate that was trusted would have needed the same The certificate has to be in date when the alert was **sent**, not when it is read, so an alert signed in April stays `valid` in December
- :tada: **MetService's certificate has lapsed again.** It had also lapsed in 2019 (the alerts of July 2019 are signed with one that expired in May) and in 2022 (more than six months, per its own answer to an Official Information Act request). The one it signs with now expired on 20 October 2026, and the alerts of 24 October and 5 and 7 November 2026 that it still serves are signed with it, so they show as `expired`: the signature matches, and the certificate was out of date when they were sent. The alerts are shown as they were, and the tab says so in a line at the foot. A Strong Wind Watch of 24 October 2026 is a fixture
- :tada: The log says once for each certificate in a run when it has expired or will within 30 days (`the signing certificate of https://www.metservice.com (...) expires on ...`), which is the cue to tell the publisher, who has let one lapse before. An alert that does not match, or cannot be checked, is logged as a warning
- :arrow_up: Add `xml-crypto` ^6.4.0 and `@xmldom/xmldom` ^0.9.12 to check the signature. `npm audit` reports 0 vulnerabilities
- :arrow_up: Update dependencies: `@tak-ps/node-cot` 14.65.0 and `eslint` 10.17.0, and raise the ranges in `package.json` to match. `typescript` stays on 6.0.3, as `typescript-eslint` still requires below 6.1.0 (7.0.2 is available)
- :tada: Add each alert as a structured `<cap version="1">` detail element on the centre point of each polygon, submitted as `properties.extensions.cap`. It holds every `<info>` block (so every language) with its headline, description and instruction as the publisher wrote them, its category, event, event codes, urgency, severity, certainty, response types and times (UTC), the colour, the `NextUpdate` and `ChanceOfUpgrade` parameters, the names of its areas (not their polygons, which are the geometry of the markers), the messages it replaces, whether it is high priority, whether its signature matches and when its certificate expires, and the feed's title and the rights it states. It is meant for the Alert tab of the CloudTAK plugin [cloudtak-plugin-capnz](https://github.com/TAK-NZ/cloudtak-plugin-capnz). ATAK ignores a detail element it does not know, and the remarks stay as they are. The element is 1.6 KB for the MetService alert and 2.6 KB for the NEMA one, which has 46 polygons, so 46 centre points
- :tada: Texts are passed on as the publisher wrote them (MetService's Code of Practice asks for information to be passed on without modification), and shortened only past 20000 characters, which stops one publisher's mistake from making every marker of an alert enormous
- :tada: An alert is high priority when the CAP-NZ technical standard (section 4.2) says it is: urgency Immediate or Expected, severity Extreme or Severe, and certainty Observed or Likely
- :rocket: An alert that gives no colour now has the colour of its CAP severity on the MetService scale (Minor yellow, Moderate orange, Severe red, Extreme dark red). NEMA's Emergency Mobile Alerts, for one, give none, so their polygons had no fill
- :rocket: The element needs a CloudTAK that carries it: the TAK-NZ fork with `cap` in `EXTENSION_ELEMENTS`. A fork build that does not list it drops the element, and the markers are as they were
- :rocket: `CAP_ELEMENT_VERSION` is raised when an attribute changes meaning or goes away, and the plugin then says it cannot read the element instead of showing something wrong. Adding an attribute needs no new version
- :white_check_mark: Add tests for these, with the two MetService alerts of its CAP Feed User Guide v1.2 and the Emergency Mobile Alert that NEMA released under the Official Information Act (OIA-2025/26-0064) as fixtures (`test/cap.test.ts`, `test/fixtures`). The MetService fixtures are real alerts that MetService serves from its feed: the two examples of its CAP Feed User Guide (17 April 2026), a Strong Wind Watch signed with the lapsed certificate (24 October 2026) and a Heavy Rain Watch of 2021 signed with a certificate from a public authority. The signature tests change them in the ways a forger would

### v1.4.3
- :bug: Submit features with the `default` Output schema, so CloudTAK styles them with the layer's Field Mappings instead of the legacy Styles. Without a `schema`, `@tak-ps/etl` posts to the legacy `/layer/<id>/cot` endpoint, which only applies the layer's Styles and ignores its Mappings. The task publishes a single unnamed Output schema, which `@tak-ps/etl` exposes as `default`
- :rocket: **Action required:** a layer that styled this ETL with the legacy Styles needs equivalent Mappings (schema `default`, destination `CoreFeature`) before it upgrades, including a default Mapping with a null query. Features without a matching Mapping are still delivered as CoT, but unstyled
- :white_check_mark: Test that the task publishes the submitted schema (`test/schema.test.ts`)
- :arrow_up: Update dependencies: `@tak-ps/etl` 11.4.1, `@tak-ps/node-cot` 14.63.0, `eslint` 10.16.0, `typescript-eslint` 8.75.0, and raise the ranges in `package.json` to match. `npm audit` reports 0 vulnerabilities, so the `npm audit --production` CI step passes. `typescript` stays on 6.0.3, as `typescript-eslint` requires below 6.1.0
### v1.4.2
- :arrow_up: Update `@tak-ps/etl` to `^11.4.0`. CloudTAK v14 requires ETLs to be on ETL-Base v11 or higher. v11 publishes Output schemas as named schemas, so this task needed no change for that, and the release also works with CloudTAK v13
- :arrow_up: Update the other dependencies within their existing ranges, which clears the `npm audit --production` findings that the deploy workflow checks
### v1.4.1
- :bug: Alert polygons now expire. CloudTAK (`@tak-ps/node-cot` >= 14.58.0) converts a Polygon with a marker `type` (`a-f-X-i`) into a marker CoT with a `<shape><polyline>`, so ATAK removes the polygon together with the marker at `stale`. A `u-d-f` drawing never expires in ATAK. This already happens on CloudTAK >= 14.58.0; this release handles its two side effects
- :bug: The polygon marker is invisible (`marker-color` with `marker-opacity: 0`, written as `<color argb>` with alpha 0), otherwise ATAK draws an unknown-type "?" on it. It must not carry an `icon`: a valid `usericon` makes ATAK move the marker to another map group, which deletes the polygon it owns. The icon stays on the separate `-center` point
- :bug: Alerts without `expires` now get `stale` = sent + 24 h for the polygon and its center point. Without it node-cot's 20 second default applies, and the polygon, which used to persist as a `u-d-f`, would vanish almost immediately
- :white_check_mark: Test the stale fallback and the conversion of the polygon marker through `CoTParser.from_geojson` (adds `@tak-ps/node-cot` as a devDependency)
- :arrow_up: `npm audit fix`, `npm audit` reports 0 vulnerabilities
### v1.4.0

- :tada: Add `capabilities.json` manifest (validated against `@tak-ps/etl`'s `StaticCapabilitiesSchema`) describing this task's permissions, compute requirements and invocation modes, embedded in the pushed image as the `com.cloudtak.capabilities` OCI annotation via `docker buildx` in CI
- :white_check_mark: Add basic test suite (`npm test`) covering the task's static config and Input/Output schemas
- :rocket: Switch to `Task.init()` for local-dev `ETL_TOKEN` auto-generation (no behavior change in Lambda)
- :arrow_up: Bump `engines` Node version requirement to 24, matching the Dockerfile runtime and `@tak-ps/etl`'s own requirement (CI's existing Node 22 is an intentional, noted divergence - not addressed here)
- :arrow_up: Bump `@tak-ps/etl` 10.9.0 → 10.22.1 (needed for `StaticCapabilitiesSchema`) and update `eslint`, `fast-xml-parser`, `typescript-eslint` to latest within existing semver ranges; resolve all npm audit advisories. `typescript` stays pinned to `^6.0.3` until `typescript-eslint` supports 7.x (its peer dependency currently caps at `<6.1.0`)
- :arrow_up: Update GitHub Actions to releases that run on Node.js 24, clearing the Node.js 20 deprecation warnings: `actions/checkout` v7, `actions/setup-node` v7, `aws-actions/configure-aws-credentials` v6 and `docker/setup-buildx-action` v4. `aws-actions/amazon-ecr-login` v2 already runs on Node.js 24. Not yet run in CI on these versions
- :rocket: Pin the workflow runners to `ubuntu-24.04` instead of `ubuntu-latest`, so the `ubuntu-latest` migration to Ubuntu 26 (starting October 19, 2026) does not change the build environment unannounced

### v1.3.8

- :bug: Fix CAP timestamps mislabeled as UTC - `sent`/`onset`/`expires` arrive as local NZ time with a numeric offset, not UTC; convert via `new Date(...).toISOString()` before assigning to `sentUTC`/`onsetUTC`/`expiresUTC`
- :rocket: Group `remarks` timestamp lines by NZ local first, then UTC, instead of alternating UTC/NZ pairs per timestamp

### v1.3.5 - v1.3.7

- :tada: Normalize date/time fields to NZ local + UTC pairs (`sentUTC`/`sentLocal`, `onsetUTC`/`onsetLocal`, `expiresUTC`/`expiresLocal`) in `metadata` and `remarks`, using `Intl.DateTimeFormat` with `Pacific/Auckland` for DST-aware NZST/NZDT formatting and relative time
- :arrow_up: Update dependencies (`eslint`, `typescript-eslint`, `@sinclair/typebox`, `@tak-ps/etl`, `fast-xml-parser`) and resolve npm audit advisories

### v1.0.0

- :tada: Initial Commit
