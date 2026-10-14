# Databricks notebook source
# MAGIC %md
# MAGIC # IFC compliance: 01 build the rule library from the Approved Document
# MAGIC Builds the building-code rules from the Approved Document PDF instead of hand-typed values. Runs as Job task 1; `02_check_submission` then reads `cx_ref_rules`.
# MAGIC
# MAGIC | Description | Table | Layer | Source | Databricks feature used |
# MAGIC |---|---|---|---|---|
# MAGIC | The Approved Document as parsed: text, tables and layout with page numbers | `cx_bronze_rule_documents` | Bronze | Approved Document PDF: `/Volumes/<catalog>/<schema>/<volume>/rulebook/<rulebook_file>` | Unity Catalog Volume, `read_files` (binaryFile), `ai_parse_document` |
# MAGIC | Every clause in the Approved Document: number, verbatim text, page | `cx_silver_clauses` | Silver | Parsed body text, split into clauses | Python on serverless compute, Delta table |
# MAGIC | Which IFC entity, property set and property holds each value | `cx_ref_ifcsg_mapping` | Reference | IFC+SG Excel Mapping File 09-2026 (public, CORENET X website): `/Volumes/<catalog>/<schema>/<volume>/rulebook/<mapping_file>` | Built-in Excel reader (`spark.read.format("excel")`), Delta table |
# MAGIC | Each in-scope clause paired with the property that holds its value | `cx_ref_clause_mapping` | Reference | Clause table + mapping file | `ai_extract` (AI Functions) with a typed schema and confidence scores, Delta table with primary key |
# MAGIC | Policy reviewer decisions per clause, kept across runs | `cx_ref_rule_reviews` | Reference | Reviewer (the sample approval step when `sample_auto_approve` is true) | Delta table with primary key, `MERGE` |
# MAGIC | The rule library: limits, conditions, clause text, page and review status per rule | `cx_ref_rules` | Reference | Clause pairing + limits extracted from the clause text | `ai_extract` (AI Functions) with a typed schema and confidence scores, Delta table with primary key and column comments |

# COMMAND ----------
# Flow of this notebook (diagram stored in the repo under docs/images).
import base64
import os

try:
    with open(os.path.join(os.getcwd(), "../../docs/images/rule-library-flow.png"), "rb") as _f:
        _img = base64.b64encode(_f.read()).decode()
    displayHTML(f'<img src="data:image/png;base64,{_img}" style="max-width:100%">')
except FileNotFoundError:
    print("Flow diagram: docs/images/rule-library-flow.png in the repo.")

# COMMAND ----------
# Parameters (set by the Job; widgets for interactive runs).
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "ifc_compliance", "Schema")
dbutils.widgets.text("volume", "landing", "Volume")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
dbutils.widgets.text("rulebook_file", "approved-document-v7.08.pdf", "Approved Document PDF (in rulebook/)")
dbutils.widgets.text("mapping_file", "ifcsg-industry-mapping-09-2026.xlsx", "IFC+SG mapping workbook (in rulebook/)")
dbutils.widgets.text("clauses_in_scope", "H.3.2.1,E.3.4.2,E.3.6.2", "Clauses in scope (comma-separated)")
dbutils.widgets.dropdown("sample_auto_approve", "false", ["true", "false"], "Sample: auto-approve drafts")
dbutils.widgets.text("kerb_rail_review_mm", "300", "Kerb rail review height (mm)")
dbutils.widgets.text("min_confidence", "0.8", "Minimum AI confidence")

# Source documents (in the governed Volume)
RULEBOOK_FILE = dbutils.widgets.get("rulebook_file")
RULEBOOK = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/rulebook/{RULEBOOK_FILE}"
MAPPING_XLSX = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/rulebook/{dbutils.widgets.get('mapping_file')}"

# Settings (accelerator choices, not from a document)
# Clauses to turn into rules, picked from the full clause table. Set by the Job parameter.
CLAUSES_IN_SCOPE = [c.strip() for c in dbutils.widgets.get("clauses_in_scope").split(",") if c.strip()]
# Sample only: approve every draft automatically. Keep false wherever a person must approve.
SAMPLE_AUTO_APPROVE = dbutils.widgets.get("sample_auto_approve") == "true"

# Railings below this height are kerb or bump rails, not fall barriers: set aside, still shown.
KERB_RAIL_REVIEW_MM = float(dbutils.widgets.get("kerb_rail_review_mm"))
# Rules scoring below this confidence wait for a reviewer before they are used.
MIN_CONFIDENCE = float(dbutils.widgets.get("min_confidence"))

print("clauses in scope:", CLAUSES_IN_SCOPE)
# Names are passed as parameters (IDENTIFIER), never pasted into the SQL text.
spark.sql("USE CATALOG IDENTIFIER(:catalog)", args={"catalog": CATALOG})
spark.sql("USE SCHEMA IDENTIFIER(:schema)", args={"schema": SCHEMA})

# COMMAND ----------
# MAGIC %md ## Bronze: parse the Approved Document
# MAGIC `ai_parse_document` reads the PDF into text, tables and layout, with page numbers. A new rulebook is parsed on arrival.

# COMMAND ----------
# Parse the PDF once; later runs reuse the stored result. A new file, or a changed file with the same
# name (newer modification time), is parsed again.
current = spark.read.format("binaryFile").load(RULEBOOK).select("modificationTime").first()["modificationTime"]
already = (
    spark.catalog.tableExists("cx_bronze_rule_documents")
    and not spark.table("cx_bronze_rule_documents")
    .where((F.col("file_name") == RULEBOOK_FILE) & (F.col("file_modified_at") == current))
    .isEmpty()
)
if already:
    print("using the stored parse in cx_bronze_rule_documents")
else:
    # read_files loads the PDF; ai_parse_document returns its text blocks, tables and figures with page numbers.
    spark.sql(
        """
      CREATE OR REPLACE TABLE cx_bronze_rule_documents
      COMMENT 'Bronze: the Approved Document PDF parsed by ai_parse_document (text, tables, layout, page numbers).'
      AS SELECT path, regexp_extract(path, '([^/]+)$', 1) AS file_name, modificationTime AS file_modified_at,
             current_timestamp() AS parsed_at,
             ai_parse_document(content) AS parsed
      FROM read_files(:rulebook, format => 'binaryFile')""",
        args={"rulebook": RULEBOOK},
    )
    print("parsed", RULEBOOK)

# What was parsed.
display(
    spark.sql("""SELECT file_name, parsed_at,
  array_size(cast(parsed:document.pages AS ARRAY<VARIANT>)) AS pages,
  array_size(cast(parsed:document.elements AS ARRAY<VARIANT>)) AS elements
  FROM cx_bronze_rule_documents""")
)

# COMMAND ----------
# MAGIC %md ## Silver: one row per clause, verbatim text and page
# MAGIC Body text is split at each clause number (for example `E.3.6.2`). The amendment-history tables are left out.

# COMMAND ----------
import re

# One row per parsed element, with its page number.
elements = spark.sql("""
  WITH e AS (SELECT file_name, posexplode(cast(parsed:document.elements AS ARRAY<VARIANT>)) AS (pos, el)
             FROM cx_bronze_rule_documents)
  SELECT file_name, pos, cast(el:type AS STRING) AS type,
         cast(el:bbox[0].page_id AS INT) + 1 AS page, cast(el:content AS STRING) AS content
  FROM e ORDER BY pos""").collect()

# Read the document version from its cover page.
cover = " ".join((r.content or "") for r in elements if r.page <= 1)
m = re.search(r"Version\s+(\d+\.\d+)\s+([A-Z][a-z]+\s+\d{4})", cover)
doc_version = f"v{m.group(1)} ({m.group(2)})" if m else None
print("document version read from the PDF:", doc_version)

# A clause starts at a line beginning with its number; one text block can hold several clauses.
clause_start = re.compile(r"(?m)^([A-P]\.\d+(?:\.\d+)*[A-Z]?(?:\.\d+)?)\s+(?=\S)")
rows, seen = [], set()
for r in elements:
    if r.type != "text" or not r.content:  # skip tables (amendment history), figures, headers
        continue
    hits = list(clause_start.finditer(r.content))
    for i, h in enumerate(hits):
        end = hits[i + 1].start() if i + 1 < len(hits) else len(r.content)
        ref = h.group(1)
        if ref in seen:  # keep the first (body) occurrence of each clause
            continue
        seen.add(ref)
        rows.append((r.file_name, doc_version, ref, r.page, r.content[h.start() : end].strip()))

# Save the clause table.
spark.createDataFrame(rows, "doc_file string, doc_version string, clause_ref string, page int, clause_text string").write.mode(
    "overwrite"
).option("overwriteSchema", "true").saveAsTable("cx_silver_clauses")
spark.sql(
    "COMMENT ON TABLE cx_silver_clauses IS 'Silver: one row per Approved Document clause, verbatim text and page, parsed from the PDF.'"
)
print("clauses:", len(rows))

# The clauses in scope.
spark.createDataFrame([(c,) for c in CLAUSES_IN_SCOPE], "clause_ref string").createOrReplaceTempView("scope_refs")
display(
    spark.sql(
        "SELECT clause_ref, page, clause_text FROM cx_silver_clauses WHERE clause_ref IN (SELECT clause_ref FROM scope_refs) ORDER BY clause_ref"
    )
)

# COMMAND ----------
# MAGIC %md ## Reference: the IFC+SG Excel Mapping File (which IFC property holds each value)
# MAGIC CORENET X's public workbook: for each component and parameter (for example Railing / Height), the IFC entity,
# MAGIC property set and property that hold the value.

# COMMAND ----------
# Read the "CX Pilot Mapping" sheet with the built-in Excel reader.
raw = spark.read.format("excel").option("headerRows", 1).option("dataAddress", "CX Pilot Mapping").load(MAPPING_XLSX)


# Pick columns by name prefix (some headers contain line breaks).
def col_starting(prefix):
    name = next(c for c in raw.columns if " ".join(c.split()).startswith(prefix))
    return F.col(f"`{name}`")


# Keep property rows only (component heading rows are left out).
mapping = (
    raw.select(
        col_starting("S/N").cast("int").alias("mapping_sn"),
        col_starting("Agency").alias("agency"),
        col_starting("Identified Component").alias("component"),
        col_starting("Identified parameters").alias("parameter"),
        col_starting("IFC4 Entities").alias("ifc_entity"),
        col_starting("IFC Sub Types").alias("ifc_subtypes"),
        col_starting("Property Set").alias("property_set"),
        col_starting("Property Name").alias("property_name"),
        col_starting("Property Type").alias("property_type"),
        col_starting("Property Unit").alias("property_unit"),
    )
    .where("mapping_sn IS NOT NULL AND NOT coalesce(property_set, '') LIKE 'Please%'")
    .withColumn("source_path", F.lit(MAPPING_XLSX))
)

mapping.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("cx_ref_ifcsg_mapping")
spark.sql(
    "COMMENT ON TABLE cx_ref_ifcsg_mapping IS 'Reference: IFC+SG Excel Mapping File 09-2026, CX Pilot Mapping sheet, as published on the CORENET X website.'"
)
print("mapping rows:", spark.table("cx_ref_ifcsg_mapping").count())
display(
    spark.sql(
        "SELECT mapping_sn, agency, component, parameter, ifc_entity, property_set, property_name, property_unit FROM cx_ref_ifcsg_mapping WHERE component IN ('Railing','Staircase') AND property_type = 'Length' ORDER BY mapping_sn"
    )
)

# COMMAND ----------
# MAGIC %md ## Reference: pair each in-scope clause with the mapping row that holds its value
# MAGIC `ai_extract` reads each clause and picks the mapping row that holds its value, from the file's own rows,
# MAGIC with a confidence score. The property is then looked up from that row. Drafts for the policy reviewer.

# COMMAND ----------
import json

# Choices: every length property in the mapping file.
choices = [
    f"{r.mapping_sn} | {r.agency} | {r.component} | {r.parameter} | {r.ifc_entity}"
    for r in spark.sql("SELECT * FROM cx_ref_ifcsg_mapping WHERE property_type = 'Length' ORDER BY mapping_sn").collect()
]

# Typed schema: the mapping row is an enum, so the answer is always a real row.
PAIR_SCHEMA = json.dumps(
    {
        "mapping_row": {
            "type": "enum",
            "labels": choices,
            "description": "The single IFC+SG mapping row (S/N | agency | component | parameter | IFC entity) that stores "
            "the exact quantity this clause sets a limit on. Match the quantity, not the wording: the depth "
            "of a stair step is called 'tread width' in the building code and 'Tread Length' in the mapping; "
            "a barrier's or handrail's height is the railing Height.",
        },
        "railing_role": {
            "type": "enum",
            "labels": ["guardrail", "handrail", "not a railing"],
            "description": "guardrail if the clause is about a safety barrier, handrail if about a handrail, otherwise not a railing.",
        },
        "rule_name": {"type": "string", "description": "A short plain-English name for the rule."},
    }
)
PAIR_INSTRUCTIONS = "The text is a clause from the Singapore building code (the Approved Document). Pick the mapping row for the quantity the clause limits."

# Clauses in scope, numbered R1, R2, ...
scope = spark.createDataFrame([(f"R{i + 1}", c) for i, c in enumerate(CLAUSES_IN_SCOPE)], "rule_id string, clause_ref string")
scope.createOrReplaceTempView("clauses_in_scope")

# Guard: each clause must exist in the Approved Document.
unknown = [
    r.clause_ref
    for r in spark.sql(
        "SELECT s.clause_ref FROM clauses_in_scope s LEFT ANTI JOIN cx_silver_clauses c ON c.clause_ref = s.clause_ref"
    ).collect()
]
assert not unknown, f"Clause numbers not found in the Approved Document: {unknown}"

spark.sql("""
CREATE OR REPLACE TABLE cx_ref_clause_mapping (
  rule_id STRING NOT NULL, clause_ref STRING, rule_name STRING, element_type STRING,
  ifc_class STRING, railing_role STRING, source_pset STRING, property_name STRING,
  review_min_mm DOUBLE COMMENT 'Accelerator setting (kerb_rail_review_mm parameter)',
  mapping_sn INT COMMENT 'Row S/N in the IFC+SG Excel Mapping File',
  mapping_source STRING, pairing_method STRING,
  pairing_confidence DOUBLE COMMENT 'ai_extract confidence score for the chosen mapping row',
  review_status STRING,
  CONSTRAINT cx_ref_clause_mapping_pk PRIMARY KEY (rule_id)
) COMMENT 'Reference: each in-scope clause paired with the IFC+SG mapping row that holds its value.'""")

# Pair each clause; the S/N of the chosen row is the join key.
spark.sql(
    """
INSERT INTO cx_ref_clause_mapping
WITH p AS (
  SELECT s.rule_id, s.clause_ref,
         ai_extract(c.clause_text, :schema,
                    options => map('version', '2.1', 'instructions', :instr, 'mode', 'precision',
                                   'enableConfidenceScores', 'true')) AS a
  FROM clauses_in_scope s JOIN cx_silver_clauses c ON c.clause_ref = s.clause_ref
),
x AS (
  SELECT rule_id, clause_ref,
         CAST(split(a:response.mapping_row.value::STRING, ' \\| ')[0] AS INT) AS mapping_sn,
         a:response.mapping_row.confidence_score::DOUBLE AS pairing_confidence,
         CASE a:response.railing_role.value::STRING WHEN 'guardrail' THEN 'guardrail'
                                                    WHEN 'handrail'  THEN 'handrail' END AS railing_role,
         a:response.rule_name.value::STRING AS rule_name
  FROM p
)
SELECT x.rule_id, x.clause_ref, x.rule_name,
       CASE WHEN x.railing_role = 'guardrail' THEN 'Barrier'
            WHEN x.railing_role = 'handrail'  THEN 'Handrail'
            WHEN m.component = 'Staircase' AND m.parameter LIKE 'Tread%' THEN 'Stair tread'
            WHEN m.component = 'Staircase' AND m.parameter LIKE 'Riser%' THEN 'Stair riser'
            ELSE concat(m.component, ' ', lower(m.parameter)) END,
       m.ifc_entity, x.railing_role, m.property_set, m.property_name,
       CASE WHEN x.railing_role = 'guardrail' THEN :review_min_mm END,
       m.mapping_sn,
       concat('IFC+SG Excel Mapping File 09-2026, CX Pilot Mapping S/N ', m.mapping_sn, ': ', m.agency, ' / ', m.component, ' / ', m.parameter),
       'ai_extract (version 2.1, precision mode) over the clause text and the mapping-file rows',
       x.pairing_confidence, 'draft: pending policy review'
FROM x LEFT JOIN cx_ref_ifcsg_mapping m ON m.mapping_sn = x.mapping_sn""",
    args={"schema": PAIR_SCHEMA, "instr": PAIR_INSTRUCTIONS, "review_min_mm": KERB_RAIL_REVIEW_MM},
)

display(
    spark.sql("""SELECT rule_id, clause_ref, rule_name, element_type, ifc_class, railing_role, source_pset,
                            property_name, pairing_confidence, mapping_source FROM cx_ref_clause_mapping ORDER BY rule_id""")
)

# Guard: each clause must be paired.
unpaired = spark.sql("SELECT rule_id, clause_ref FROM cx_ref_clause_mapping WHERE ifc_class IS NULL OR property_name IS NULL").collect()
assert not unpaired, f"No mapping row found for: {[(u.rule_id, u.clause_ref) for u in unpaired]}"

# COMMAND ----------
# MAGIC %md ## Reference: rule library, limits extracted from the clause text
# MAGIC `ai_extract` reads each clause's limits in mm and its conditions, with a confidence score. Each rule is a
# MAGIC draft until a policy reviewer approves it. The table's columns, by where their values come from:
# MAGIC
# MAGIC | Columns | Source |
# MAGIC |---|---|
# MAGIC | `clause_ref`, `clause_text`, `source_page`, `doc_version`, `source_path` | Approved Document PDF |
# MAGIC | `min_mm`, `max_mm`, `clause_condition`, `limit_confidence` | Extracted from the clause text by `ai_extract` |
# MAGIC | `ifc_class`, `source_pset`, `property_name`, `railing_role`, `rule_name`, `element_type`, `mapping_source` | Clause-to-mapping pairing (IFC+SG Excel Mapping File) |
# MAGIC | `review_min_mm` | Accelerator setting |
# MAGIC | `review_status`, `is_active`, `reviewer`, `reviewed_at` | Policy reviewer decision (set in the review step) |

# COMMAND ----------
# Typed schema: numbers for the limits, text for the conditions.
LIMIT_SCHEMA = json.dumps(
    {
        "min_mm": {
            "type": "number",
            "description": "Minimum allowed value in millimetres for the general case (the case that applies "
            "to buildings in general). Leave empty if the clause sets no minimum.",
        },
        "max_mm": {
            "type": "number",
            "description": "Maximum allowed value in millimetres for the general case. Leave empty if the clause sets no maximum.",
        },
        "measured_from": {
            "type": "string",
            "description": "Where or how the value is measured, as stated in the clause (for example "
            "'above the pitch line'). Leave empty if the clause does not say.",
        },
        "other_cases": {
            "type": "string",
            "description": "Every other case or exception with its own value (for example a different limit "
            "for a building type). Leave empty if none.",
        },
    }
)
LIMIT_INSTRUCTIONS = "The text is a clause from the Singapore building code (the Approved Document). Convert metres to millimetres."

# The rule library table.
spark.sql("""
CREATE OR REPLACE TABLE cx_ref_rules (
  rule_id STRING NOT NULL COMMENT 'Rule identifier',
  clause_ref STRING COMMENT 'Approved Document clause reference',
  rule_name STRING, element_type STRING COMMENT 'Label shown to officers',
  ifc_class STRING COMMENT 'IFC4 entity class the rule applies to',
  railing_role STRING COMMENT 'For IfcRailing: guardrail or handrail; NULL = all elements of the class',
  source_pset STRING COMMENT 'Property set holding the value, looked up from the IFC+SG Excel Mapping File',
  property_name STRING,
  min_mm DOUBLE COMMENT 'Minimum allowed value in mm, extracted from the clause text',
  max_mm DOUBLE COMMENT 'Maximum allowed value in mm, extracted from the clause text',
  review_min_mm DOUBLE COMMENT 'Accelerator setting (kerb_rail_review_mm parameter)',
  source_doc STRING, source_path STRING COMMENT 'Location of the source PDF in the Volume',
  doc_version STRING COMMENT 'Read from the PDF cover page',
  effective_from DATE COMMENT 'To be confirmed by the regulator',
  clause_condition STRING COMMENT 'How the value is measured and other cases in the clause, recorded for the reviewer',
  clause_text STRING COMMENT 'Verbatim clause text from the Approved Document',
  source_page INT, extraction_method STRING, mapping_source STRING,
  limit_confidence DOUBLE COMMENT 'ai_extract confidence score for the extracted limits',
  review_status STRING, is_active BOOLEAN COMMENT 'True only for approved, unchanged rules; the pipeline uses active rules only',
  reviewer STRING, reviewed_at TIMESTAMP,
  CONSTRAINT cx_ref_rules_pk PRIMARY KEY (rule_id)
) COMMENT 'Reference: IFC compliance rule library. Limits extracted from the Approved Document; draft until approved by a policy reviewer.'""")

spark.sql(
    """
INSERT INTO cx_ref_rules
WITH x AS (
  SELECT m.*, c.doc_version, c.clause_text, c.page,
         ai_extract(c.clause_text, :schema,
                    options => map('version', '2.1', 'instructions', :instr, 'mode', 'precision',
                                   'enableConfidenceScores', 'true')) AS lim
  FROM cx_ref_clause_mapping m JOIN cx_silver_clauses c ON c.clause_ref = m.clause_ref
)
SELECT rule_id, clause_ref, rule_name, element_type, ifc_class, railing_role, source_pset, property_name,
       lim:response.min_mm.value::DOUBLE, lim:response.max_mm.value::DOUBLE, review_min_mm,
       'Approved Document', :source_path, doc_version, CAST(NULL AS DATE),
       coalesce(nullif(concat_ws(' ',
                  CASE WHEN nullif(lim:response.measured_from.value::STRING, '') IS NOT NULL
                       THEN concat('How measured: ', lim:response.measured_from.value::STRING, '.') END,
                  CASE WHEN nullif(lim:response.other_cases.value::STRING, '') IS NOT NULL
                       THEN concat('Other cases: ', lim:response.other_cases.value::STRING) END), ''), 'None stated'),
       clause_text, page,
       'ai_extract (version 2.1, precision mode) over the parsed clause text', mapping_source,
       least(coalesce(lim:response.min_mm.confidence_score::DOUBLE, 1.0),
             coalesce(lim:response.max_mm.confidence_score::DOUBLE, 1.0)),
       'draft: pending policy review', false, CAST(NULL AS STRING), CAST(NULL AS TIMESTAMP)
FROM x""",
    args={"schema": LIMIT_SCHEMA, "instr": LIMIT_INSTRUCTIONS, "source_path": RULEBOOK},
)

# The draft rules, before review.
display(
    spark.sql("""SELECT rule_id, clause_ref, rule_name, min_mm, max_mm, limit_confidence, review_status,
                            clause_condition, source_page FROM cx_ref_rules ORDER BY rule_id""")
)

# COMMAND ----------
# MAGIC %md ## Review: record the policy reviewer's decisions
# MAGIC Decisions live in `cx_ref_rule_reviews`, which is never overwritten, so an approval survives every re-run.
# MAGIC Each approval keeps a snapshot of the approved rule. The reviewer records decisions through an app or SQL
# MAGIC (`INSERT`/`MERGE` into `cx_ref_rule_reviews`). With `sample_auto_approve = true` (sample only), this cell approves
# MAGIC every draft not yet reviewed. Clauses already reviewed are kept.

# COMMAND ----------
spark.sql("""
CREATE TABLE IF NOT EXISTS cx_ref_rule_reviews (
  clause_ref STRING NOT NULL, doc_version STRING NOT NULL,
  decision STRING COMMENT 'approved or rejected',
  approved_mapping_sn INT, approved_min_mm DOUBLE, approved_max_mm DOUBLE, approved_rule_name STRING, approved_condition STRING,
  reviewer STRING, reviewed_at TIMESTAMP, note STRING,
  CONSTRAINT cx_ref_rule_reviews_pk PRIMARY KEY (clause_ref, doc_version)
) COMMENT 'Reference: policy reviewer decisions on rules. Kept across runs.'""")

if SAMPLE_AUTO_APPROVE:
    spark.sql("""
    MERGE INTO cx_ref_rule_reviews v
    USING (SELECT r.clause_ref, r.doc_version, m.mapping_sn, r.min_mm, r.max_mm, r.rule_name, r.clause_condition
           FROM cx_ref_rules r JOIN cx_ref_clause_mapping m USING (rule_id)) d
    ON v.clause_ref = d.clause_ref AND v.doc_version = d.doc_version
    WHEN NOT MATCHED THEN INSERT (clause_ref, doc_version, decision, approved_mapping_sn, approved_min_mm, approved_max_mm,
                                  approved_rule_name, approved_condition, reviewer, reviewed_at, note)
      VALUES (d.clause_ref, d.doc_version, 'approved', d.mapping_sn, d.min_mm, d.max_mm, d.rule_name, d.clause_condition,
              'Sample auto-approval', current_timestamp(), 'Approved automatically (sample_auto_approve)')""")
else:
    print("Waiting for reviewer decisions in cx_ref_rule_reviews (sample_auto_approve is false).")
display(spark.table("cx_ref_rule_reviews"))

# COMMAND ----------
# MAGIC %md ## Activate the approved rules
# MAGIC Updates each rule's status from the reviewer's decision. Approved rules become active (`is_active = true`) with
# MAGIC their approved values; the rest are held back. The pipeline checks the building against active rules only.

# COMMAND ----------
spark.sql(
    """
MERGE INTO cx_ref_rules r
USING (
  SELECT r.rule_id, v.decision, v.reviewer, v.reviewed_at, v.approved_rule_name, v.approved_condition,
         v.approved_mapping_sn = m.mapping_sn
           AND v.approved_min_mm <=> r.min_mm AND v.approved_max_mm <=> r.max_mm AS unchanged,
         least(r.limit_confidence, m.pairing_confidence) AS confidence
  FROM cx_ref_rules r
  JOIN cx_ref_clause_mapping m USING (rule_id)
  LEFT JOIN cx_ref_rule_reviews v ON v.clause_ref = r.clause_ref AND v.doc_version = r.doc_version
) d ON r.rule_id = d.rule_id
WHEN MATCHED THEN UPDATE SET
  r.review_status = CASE
      WHEN d.decision = 'rejected' THEN 'rejected'
      WHEN d.decision = 'approved' AND d.unchanged THEN 'approved'
      WHEN d.decision = 'approved' THEN 'needs review: changed since approval'
      WHEN d.confidence < :min_confidence THEN 'needs review: low confidence'
      ELSE 'draft: pending policy review' END,
  r.is_active   = (d.decision = 'approved' AND coalesce(d.unchanged, false)),
  r.reviewer    = d.reviewer,
  r.reviewed_at = d.reviewed_at,
  r.rule_name   = coalesce(d.approved_rule_name, r.rule_name),
  r.clause_condition = coalesce(d.approved_condition, r.clause_condition)""",
    args={"min_confidence": MIN_CONFIDENCE},
)

# The rule library, with each rule's review status.
display(
    spark.sql("""SELECT rule_id, clause_ref, review_status, is_active, min_mm, max_mm, limit_confidence, reviewer,
                            source_page, doc_version, clause_condition, clause_text, source_path, mapping_source
                     FROM cx_ref_rules ORDER BY rule_id""")
)

# Guard: each rule must have a limit, and at least one rule must be approved for the pipeline to run.
missing = spark.sql("""SELECT m.rule_id FROM cx_ref_clause_mapping m LEFT JOIN cx_ref_rules r USING (rule_id)
                       WHERE r.rule_id IS NULL OR (r.min_mm IS NULL AND r.max_mm IS NULL)""").collect()
assert not missing, f"No limit extracted for: {[b.rule_id for b in missing]}"
assert not spark.table("cx_ref_rules").where("is_active").isEmpty(), (
    "No approved rules yet: record decisions in cx_ref_rule_reviews, then re-run."
)
