# IFC compliance accelerator for CORENET X submissions

> **Disclaimer: sample code, not production-ready.**
> This is not an official Databricks product and is not covered by Databricks support. This repository is a reference implementation for learning and evaluation. It is provided as is, without warranty or support. It has not been hardened, load-tested or security-reviewed for production use. Test it thoroughly in a non-production workspace, with your own data, security, governance and review processes, before deploying anything based on it to production. AI-extracted rules are drafts: a qualified person must review and approve every rule before results are relied on. Results do not replace a regulatory plan check.

Checks building information models (IFC4, IFC+SG) in a CORENET X submission against building-code rules on Databricks, with trace-back from every finding to the IFC element (GlobalId).

- **Rules from the rulebook:** `ai_parse_document` reads the Approved Document PDF. `ai_extract` then pairs each in-scope clause with the IFC+SG mapping row that holds its value and reads the limits, with confidence scores. Only rules a reviewer approves are used.
- **Medallion pipeline:** IFC models and the manifest land in a Unity Catalog Volume. Bronze registers the files, Silver parses element properties with the open-source [`ifcopenshell`](https://ifcopenshell.org) library, and Gold applies every approved rule. A metric view then defines the measures.
- **Consumption:** an AI/BI dashboard and a Genie Agent read the same governed measures.
- **Optional 3D check:** finds which railings stand on RC kerbs, using element geometry and spatial SQL.

![Architecture](docs/images/architecture.png)

## Deploy with Declarative Automation Bundles (recommended)

Deploy this project with [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) (DABs, formerly Databricks Asset Bundles), not by importing notebooks by hand. The bundle defines the Lakeflow job, the landing Volume, the dashboard and the Genie Agent as code. You can then review changes in Git, deploy the same definition to dev and prod, and run the deployment from CI/CD.

No workspace URL, warehouse ID, token or principal is stored in this repository. Supply them at deploy time:

```bash
# 1. Authenticate the Databricks CLI (creates a local profile; nothing is written to the repo)
databricks auth login --host <workspace-url> --profile <profile>

# 2. Validate and deploy a development copy
databricks bundle validate -t dev -p <profile> --var warehouse_id=<sql-warehouse-id>
databricks bundle deploy   -t dev -p <profile> --var warehouse_id=<sql-warehouse-id> \
  --var catalog=<catalog> --var schema=<existing-schema>

# 3. Upload documents and a submission to the landing Volume (see "Data you supply")
# 4. Run the job
databricks bundle run ifc_compliance_job -t dev -p <profile>

# 5. Add the Genie Agent: it needs the tables from the first run.
#    Uncomment "- resources/genie/*.yml" under include: in databricks.yml, then deploy again
databricks bundle deploy -t dev -p <profile> --var warehouse_id=<sql-warehouse-id> \
  --var catalog=<catalog> --var schema=<existing-schema>
```

Production deploys use `-t prod`. The jobs run as the service principal, and files deploy to that principal's own workspace folder. Run production deploys from CI/CD authenticated as the same service principal, so the deploying identity is the one granted `CAN_MANAGE`:

```bash
databricks bundle deploy -t prod -p <profile> \
  --var warehouse_id=<sql-warehouse-id> --var service_principal_id=<application-id> \
  --var catalog=<catalog> --var schema=<schema> --var failure_email=<team-distribution-list>
```

In CI/CD, pass the same values as `BUNDLE_VAR_<name>` environment variables, and authenticate with workload identity federation or OAuth for the service principal, never a personal token. Databricks recommends [service principals for production deployments](https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes). See also [run as](https://docs.databricks.com/aws/en/dev-tools/bundles/run-as).

### Bundle variables

| Variable | Default | Purpose |
|---|---|---|
| `catalog` | `main` | Catalog for the tables and the Volume |
| `schema` | `ifc_compliance` | Existing schema for the tables and the Volume |
| `volume_name` | `landing` | Managed landing Volume created by the bundle |
| `warehouse_id` | none (required) | SQL warehouse for the dashboard and Genie Agent |
| `clauses_in_scope` | `H.3.2.1,E.3.4.2,E.3.6.2` | Approved Document clauses to turn into rules |
| `sample_auto_approve` | `false` (`true` in `dev`) | Sample only: approve draft rules automatically |
| `service_principal_id` | none (required for `prod`) | Service principal application ID that runs production jobs |
| `failure_email` | none (required for `prod`) | Address emailed when a production job run fails |

Two more settings are job parameters with defaults: `kerb_rail_review_mm` (300) and `min_confidence` (0.8). Change them per run, or in `resources/ifc_compliance.job.yml`.

## Repository layout

```
databricks.yml                     Bundle definition: variables, dev and prod targets
resources/
  ifc_compliance.job.yml           Job: 01 rule library -> 02 check submission (file-arrival trigger)
  kerb_check.job.yml               Optional job: 03 railings on kerbs
  landing.volume.yml               Managed landing Volume
  ifc_compliance.dashboard.yml     AI/BI dashboard
  genie/ifc_compliance.genie.yml   Genie Agent (table names from bundle variables); enabled after the first run
src/
  notebooks/
    01_build_rule_library.py       Approved Document -> clauses -> AI-paired, reviewed rules
    02_check_submission.py         IFC + manifest -> Bronze / Silver / Gold -> metric view
    03_check_railing_kerbs.py      3D bounding boxes -> spatial SQL -> railing / kerb position
  dashboards/ifc_compliance.lvdash.json
docs/images/                       Architecture and flow diagrams (Mermaid source + PNG)
fixtures/generate_sample_data.py   Generator for the synthetic sample submission
fixtures/sample/                   Synthetic sample: SAMPLE-ARC-0001.ifc + manifest.json (invented data)
tests/                             Unit tests (pytest), run locally without a workspace
```

## Data you supply

Upload these files to the landing Volume after deploying:

| Path in the Volume | File | Where to get it | In this repo? |
|---|---|---|---|
| `rulebook/<rulebook_file>` | Approved Document PDF (Singapore building control) | Linked from the [Codes and Regulations](https://info.corenet.gov.sg/resources/codes-and-regulations) page of the CORENET X website | No. Download the current version from the source |
| `rulebook/<mapping_file>` | IFC+SG Excel Mapping File (sheet `CX Pilot Mapping`) | [IFC+SG Excel Mapping File](https://info.corenet.gov.sg/ifc-sg/requirements---submission/ifc-sg-excel-mapping-file) on the CORENET X website | No. Download the latest version from the source |
| `corenet/*.ifc` | IFC4 models of one submission | Your submission | Synthetic sample only: `fixtures/sample/SAMPLE-ARC-0001.ifc` |
| `corenet/manifest.json` | Submission manifest | Your submission | Synthetic sample only: `fixtures/sample/manifest.json` |

The two reference documents are not redistributed here. Each owner publishes and updates them, so always use the current version and check the publisher's terms of use. Set `rulebook_file` and `mapping_file` (job parameters / notebook widgets in `01_build_rule_library.py`) to the downloaded file names.

### Synthetic sample submission

`fixtures/sample/` holds an invented submission, so the pipeline can run without real data. It contains no personal data: the IFC header has no author or organisation, and the file has no owner-history, person or organisation records.

| File | Contents |
|---|---|
| `SAMPLE-ARC-0001.ifc` | IFC4, 2 storeys. Guardrails with heights 1100, 1000, 900 mm and an empty value (0), a 150 mm bump rail standing on an `RC KERB 150` slab, a handrail, and 2 stair flights (tread 280 and 250 mm). Simple 3D boxes, so the kerb check finds the kerb. |
| `manifest.json` | Manifest fields the pipeline reads. It lists the sample model, one model that was not received (to show the linkage check) and one agency document. |

```bash
# Regenerate (optional) and upload the sample (create the folders once)
uv run python fixtures/generate_sample_data.py fixtures/sample
databricks fs mkdir dbfs:/Volumes/<catalog>/<schema>/<volume>/corenet -p <profile>
databricks fs mkdir dbfs:/Volumes/<catalog>/<schema>/<volume>/rulebook -p <profile>
databricks fs cp fixtures/sample/ dbfs:/Volumes/<catalog>/<schema>/<volume>/corenet/ --recursive -p <profile>
```

### Personal and confidential data

Real submissions contain personal data. The manifest holds names, identification numbers, contact details and signer certificates. IFC models can hold author and organisation names (for example in `IfcOwnerHistory`) and project details.

- Never commit real submissions, manifests or customer documents to Git. `.gitignore` blocks `*.ifc`, `manifest*.json`, `*.pdf` and `*.xlsx` as a safety net, with an exception for the two synthetic sample files only.
- Mask or remove personal data before files land in the Volume, or restrict the raw tables and apply Unity Catalog row filters and column masks.
- Grant `READ VOLUME` / `WRITE VOLUME` on the landing Volume, and `SELECT` on the tables, only to the groups that need them.

## How it works

### 01 Build the rule library (job task 1)

![Rule library flow](docs/images/rule-library-flow.png)

| Table | Layer | Built with |
|---|---|---|
| `cx_bronze_rule_documents` | Bronze | `read_files` (binaryFile) + `ai_parse_document`; re-parsed only when the PDF changes |
| `cx_silver_clauses` | Silver | Every clause with verbatim text and page |
| `cx_ref_ifcsg_mapping` | Reference | Built-in Excel reader (`spark.read.format("excel")`) |
| `cx_ref_clause_mapping` | Reference | `ai_extract` with a typed schema (enum of real mapping rows), precision mode, confidence scores |
| `cx_ref_rules` | Reference | `ai_extract` reads the limits; draft until approved |
| `cx_ref_rule_reviews` | Reference | Reviewer decisions, never overwritten; approvals snapshot the approved values |

Rules become active only when a reviewer has approved them and the extracted values still match the approval. Reviewers record decisions in `cx_ref_rule_reviews` with SQL or an app. `sample_auto_approve=true` approves drafts automatically, which is for trying the sample only.

### 02 Check the submission (job task 2)

![Pipeline flow](docs/images/pipeline-flow.png)

| Table | Layer | Built with |
|---|---|---|
| `cx_bronze_ifc_files` | Bronze | Built-in `binaryFile` reader (metadata only); each run appends, tagged `run_id` and `ingested_at` |
| `cx_bronze_manifest`, `cx_silver_submission_files` | Bronze / Silver | `read_files` (JSON) + `explode`; Bronze appends one row per run, Silver holds the current manifest |
| `cx_silver_ifc_properties` | Silver | `mapInPandas` + `ifcopenshell`, one model per Spark job |
| `cx_silver_elements` | Silver | One row per element, values in mm; an empty regulatory value is kept as missing |
| `cx_gold_compliance_results` | Gold | Every element checked against every approved rule in scope, with status and GlobalId |
| `cx_gold_compliance_metrics` | Gold | Unity Catalog metric view used by the dashboard and Genie |

Values are read from the property set named in the IFC+SG mapping, for example `SGPset_RailingDimension.Height` for railing height. A generic default in another property set is never used in place of an empty regulatory value.

### 03 Railings on kerbs (optional job)

Builds 3D bounding boxes of railings and `RC KERB` slabs with the `ifcopenshell` geometry engine. Spatial SQL (`ST_MakeEnvelope`, `ST_Buffer`, `ST_Intersects`) then finds which kerb each railing touches. See the [ST geospatial functions](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-st-geospatial-functions) for requirements. Bounding boxes are a first pass; confirm flagged rows in an IFC viewer.

## Databricks practices applied

| Practice | Where |
|---|---|
| Infrastructure as code with Declarative Automation Bundles; `dev` (development mode) and `prod` (production mode) targets | `databricks.yml`, `resources/` |
| No hard-coded workspace values: catalog, schema, Volume, warehouse and principal are variables or job parameters | `databricks.yml`, notebook widgets |
| Production runs as a service principal, deployed to that principal's own folder from the `main` branch | `targets.prod` |
| Unity Catalog for all data: managed Volume, Delta tables with primary keys and comments, metric view | `resources/landing.volume.yml`, notebooks |
| Serverless jobs on the latest serverless environment (version 6), with a pinned dependency (`ifcopenshell==0.9.0`) | `resources/*.job.yml` |
| One run at a time with queueing, so runs never write the same tables concurrently | `max_concurrent_runs: 1`, `queue` |
| Failure email in production; retries left to serverless auto-optimization (on by default, as Databricks recommends) | `targets.prod` `email_notifications` |
| SQL takes names and values as parameters (`IDENTIFIER(:name)`, `args=`), not pasted strings | notebooks |
| Bronze keeps every submission received (append-only, one `run_id` per run) | `02_check_submission.py` |
| A model that cannot be opened stops the run instead of dropping out of the results | `02_check_submission.py` |
| Event-driven runs: file-arrival trigger on `corenet/` only | `trigger.file_arrival` |
| Task-specific AI Functions with typed output and confidence scores, plus a human approval gate | `01_build_rule_library.py` |
| Governed measures defined once in a metric view, shared by the dashboard and Genie; every dashboard dataset follows the bundle's catalog and schema | `02_check_submission.py`, `resources/ifc_compliance.dashboard.yml` |
| Unit and configuration tests, run in CI on every push; PEP 8 lint with ruff | `tests/`, `.github/workflows/tests.yml`, `pyproject.toml` |

## Testing

This sample was deployed to a development workspace with `databricks bundle deploy -t dev` and run end to end on the synthetic sample. The rules, Gold results, metric view, kerb check, dashboard datasets and Genie Agent all returned the expected values. Repeat this in your own non-production workspace before relying on it.


```bash
uv sync --group dev
uv run pytest          # tests (also run by GitHub Actions on every push)
uv run ruff check .    # lint
```

Run them before every deploy (and in CI). They need no workspace:

| Test file | Checks |
|---|---|
| `tests/test_ifc_parse.py` | Builds a small IFC model in memory and runs the notebook's property parse: regulatory value, storey, building, units; batches; an unreadable model stops the parse |
| `tests/test_notebooks.py` | Every notebook is valid Python, reads catalog and schema from parameters, and passes SQL values as parameters |
| `tests/test_bundle_config.py` | Dashboard datasets follow the bundle catalog and schema; widget fields match dataset columns; Genie table names use bundle variables and IDs are valid; every job parameter is read by a notebook; production jobs email on failure; no workspace URLs, user paths or tokens in the repo |

Before production, add integration tests on a non-production workspace: deploy with `-t dev`, run the job on the synthetic sample, and assert the Gold row counts and statuses (expected on the sample: 8 checks, 4 compliant, 2 breaches, 1 set aside, 1 value missing).

## Known limitations

- **Dashboard Genie link:** the dashboard file holds no workspace IDs. To make the dashboard's "Ask Genie" use the bundle's Genie Agent, select it in the dashboard settings after the first deploy.
- **Settings, not rules:** the job parameters `kerb_rail_review_mm` (300 mm) and `min_confidence` (0.8) are sample settings, not values from the Approved Document. Review them with the rule owner.
- **Scope:** only property-based rules on single elements. Rules that compare elements (for example window area against room floor area) need relationship or geometry data that many IFC exports omit.
- **File-arrival trigger:** without file events enabled on the storage, the watched location can hold up to 10,000 files ([file arrival triggers](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers)). Archive processed submissions out of `corenet/`.
- **Kerb check:** kerbs are found by the type name `RC KERB`, a modelling convention; adjust the filter in `03_check_railing_kerbs.py` to your models.
- **Clause conditions** (building-use thresholds, exceptions) are recorded for the reviewer in `clause_condition`, not modelled as separate rules.

## Getting help

Databricks support doesn't cover this content. For questions or bugs, open an issue in this repository; the maintainers help on a best-effort basis.

## License

Copyright (2026) Databricks, Inc. The source in this repository is provided subject to the [Databricks License](https://databricks.com/db-license-source). All included or referenced third-party libraries are subject to their own licenses:

| Library | License | Source |
|---|---|---|
| ifcopenshell | LGPL-3.0-or-later | [IfcOpenShell](https://github.com/IfcOpenShell/IfcOpenShell) |
| pandas | BSD-3-Clause | [pandas](https://github.com/pandas-dev/pandas) |
| numpy | BSD-3-Clause | [numpy](https://github.com/numpy/numpy) |
| PyYAML (tests) | MIT | [PyYAML](https://github.com/yaml/pyyaml) |
| pytest (tests) | MIT | [pytest](https://github.com/pytest-dev/pytest) |
| ruff (development) | MIT | [ruff](https://github.com/astral-sh/ruff) |

See [NOTICE](NOTICE) for how the synthetic sample data was generated.

