# ETL-CAP-NZ

<p align='center'>Bring CAP-NZ (Common Alerting Protocol - New Zealand) data from RSS and Atom feeds</p>

## Data Source

| Alerting authority | CAP feed | Content |
|---|---|---|
| GNS Science | https://api.geonet.org.nz/cap/1.2/GPA1.0/feed/atom1.0/quake | Earthquake |
| MetService | https://alerts.metservice.com/cap/rss | Severe weather |
| NEMA, CDEM Groups, Ministry of Health, New Zealand Police, Ministry for Primary Industries, Fire and Emergency New Zealand | https://alerthub.civildefence.govt.nz/rss/pwp or https://alerthub.civildefence.govt.nz/atom/pwp | Emergency Mobile Alert |

## What is shown
An alert is an invisible polygon marker for each polygon of the alert, a centre point with the icon of its event, and the remarks for ATAK. The colour is the one the publisher gives (`ColourCodeHex`, else `ColourCode`), else the one of the CAP severity on the MetService scale: Minor yellow, Moderate orange, Severe red and Extreme dark red.

Only an alert whose `status` is `Actual` is shown. A message that a later `Update` or `Cancel` names in its `references` is not shown. The task cannot send a deletion, so a marker that an earlier run put on the TAK Server stays until its own expiry.

An alert can have several `info` blocks (English and te reo Māori, or the parts of an event) and several areas. The markers are made from the English `info`, or the first one when there is none.

### The alert in CloudTAK
The centre point of each alert also carries the alert as a structured `<cap>` detail element: every `info` block with its texts as the publisher wrote them, the times, the urgency, severity and certainty, the colour, the next update and chance of upgrade where the publisher gives them, the area names, what the alert replaces, whether it is high priority under CAP-NZ, and what is known of its signature. The Alert tab of [cloudtak-plugin-capnz](https://github.com/TAK-NZ/cloudtak-plugin-capnz) draws it. It needs the TAK-NZ fork of CloudTAK, which carries the element. ATAK ignores it, and the remarks hold the text as before. The invisible polygon markers do not carry it, and the polygons are not in it: they are the geometry of the markers. The element is described in the README of the plugin.

### Signatures
MetService signs its alerts. The task checks the signature of every signed alert and says the result in the log, in the remarks and in the tab. **It never decides whether an alert is shown**: MetService says its signature is a courtesy that consumers must not reject, and an alert that was changed may still be a warning that someone needs.

| Result | Meaning |
|---|---|
| `none` | The alert is not signed |
| `valid` | The signature matches the alert, and the certificate was in date when the alert was sent |
| `expired` | The signature matches the alert, but the certificate was out of date when the alert was sent |
| `unverified` | The signature could not be checked: an algorithm that is not accepted, no certificate, or a signature that is not one envelope of the whole alert |
| `invalid` | The signature does not match the alert: it was changed after it was signed, the signature is another alert's, or the publisher made a mistake |

A match says the alert is as it was signed. It does not say who signed it: a certificate can be made by anyone, and MetService's is self-signed with no published way to check it. That the alert is the publisher's comes from where it was fetched, over HTTPS from the publisher's own feed. So there is nothing to set up, and nothing to do when a certificate is renewed.

When a signing certificate has expired, or will within 30 days, the log says so once per run. MetService let its certificate lapse for more than six months in 2022 because the renewal email went to a person who had left, so that line is the cue to tell the publisher.

## Example Data

![MetService weather alert](docs/etl-capnz.png)

## Deployment

Deployment into the CloudTAK environment for ETL tasks is done via automatic releases to the TAK.NZ AWS environment.

Github actions will build and push docker releases on every version tag which can then be automatically configured via the
CloudTAK API.

### GitHub Actions Setup

The workflow uses GitHub variables and secrets to make it reusable across different ETL repositories.

#### Organization Variables (recommended)
- `DEMO_STACK_NAME`: Name of the demo stack (default: "Demo")
- `PROD_STACK_NAME`: Name of the production stack (default: "Prod")

#### Organization Secrets (recommended)
- `DEMO_AWS_ACCOUNT_ID`: AWS account ID for demo environment
- `DEMO_AWS_REGION`: AWS region for demo environment
- `DEMO_AWS_ROLE_ARN`: IAM role ARN for demo environment
- `PROD_AWS_ACCOUNT_ID`: AWS account ID for production environment
- `PROD_AWS_REGION`: AWS region for production environment
- `PROD_AWS_ROLE_ARN`: IAM role ARN for production environment

#### Repository Variables
- `ETL_NAME`: Name of the ETL (default: repository name)

#### Repository Secrets (alternative to organization secrets)
- `AWS_ACCOUNT_ID`: AWS account ID for the environment
- `AWS_REGION`: AWS region for the environment
- `AWS_ROLE_ARN`: IAM role ARN for the environment

These variables and secrets can be set in the GitHub organization or repository settings under Settings > Secrets and variables.

### Manual Deployment

For manual deployment you can use the `scripts/etl/deploy-etl.sh` script from the [CloudTAK](https://github.com/TAK-NZ/CloudTAK/) repo.
As an example: 
```
../CloudTAK/scripts/etl/deploy-etl.sh Demo v1.0.0 --profile tak-nz-demo
```

### CloudTAK Configuration

When registering this ETL as a task in CloudTAK:

- Use the `<repo-name>.png` file in the main folder of this repository as the Task Logo
- Use the raw GitHub URL of this README.md file as the Task Markdown Readme URL

This will ensure proper visual identification and documentation for the task in the CloudTAK interface.

## Development

TAK.NZ provided Lambda ETLs are currently all written in [NodeJS](https://nodejs.org/en) through the use of a AWS Lambda optimized
Docker container. Documentation for the Dockerfile can be found in the [AWS Help Center](https://docs.aws.amazon.com/lambda/latest/dg/images-create.html)

```sh
npm install
```

Add a .env file in the root directory that gives the ETL script the necessary variables to communicate with a local ETL server.
When the ETL is deployed the `ETL_API` and `ETL_LAYER` variables will be provided by the Lambda Environment

```json
{
    "ETL_API": "http://localhost:5001",
    "ETL_LAYER": "19",
    "RSS_URL": "https://alerts.metservice.com/cap/rss"
}
```

To run the task, ensure the local [CloudTAK](https://github.com/TAK-NZ/CloudTAK/) server is running and then run with typescript runtime
or build to JS and run natively with node

```
ts-node task.ts
```

```
npm run build
cp .env dist/
node dist/task.js
```

## License

TAK.NZ is distributed under [AGPL-3.0-only](LICENSE)  
Copyright (C) 2025 - Christian Elsen, Team Awareness Kit New Zealand (TAK.NZ)