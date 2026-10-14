# Databricks notebook source
# MAGIC %md
# MAGIC # IFC compliance: 02 check a CORENET X submission
# MAGIC Checks a CORENET X submission against the rule library: IFC models and manifest in, compliance results with trace-back out. No 3D geometry is read.
# MAGIC
# MAGIC | Description | Table | Layer | Source | Databricks feature used |
# MAGIC |---|---|---|---|---|
# MAGIC | The IFC models received, one row per model per run (history kept): path, size, time, discipline | `cx_bronze_ifc_files` | Bronze | `/Volumes/<catalog>/<schema>/<volume>/corenet/*.ifc` | Built-in `binaryFile` reader (metadata only), Delta table |
# MAGIC | The submission manifest as received, with its header, one row per run (history kept) | `cx_bronze_manifest` | Bronze | `/Volumes/<catalog>/<schema>/<volume>/corenet/manifest.json` (personal data masked before upload) | `read_files` (JSON), Delta table |
# MAGIC | Every file the submission lists: agency, section, type, fileHash | `cx_silver_submission_files` | Silver | Manifest attachment list | `read_files` + `explode` in SQL, Delta table |
# MAGIC | One row per property of each railing and stair flight | `cx_silver_ifc_properties` | Silver | IFC models, parsed with the open-source `ifcopenshell` library; element types from the approved rules | `mapInPandas` (pandas function API) on serverless compute |
# MAGIC | One row per element: values in mm, railing role, submission key | `cx_silver_elements` | Silver | Element properties | Spark SQL, Delta table |
# MAGIC | One row per element checked against an approved rule: value, status, IFC GlobalId | `cx_gold_compliance_results` | Gold | Approved rules in `cx_ref_rules` + elements | Spark SQL, Delta table |
# MAGIC | Governed measures: breaches to review, value missing, compliance rate | `cx_gold_compliance_metrics` | Gold | Compliance results + rules | Unity Catalog metric view |
# MAGIC
# MAGIC Runs as Job task 2 after `01_build_rule_library`; a new file in `landing/corenet` starts the Job. Values are read from the property set the IFC+SG mapping names (an empty value is reported as missing). Results feed the dashboard and Genie.

# COMMAND ----------
# Flow of this notebook (diagram stored in the repo under docs/images).
import base64
import os

try:
    with open(os.path.join(os.getcwd(), "../../docs/images/pipeline-flow.png"), "rb") as _f:
        _img = base64.b64encode(_f.read()).decode()
    displayHTML(f'<img src="data:image/png;base64,{_img}" style="max-width:100%">')
except FileNotFoundError:
    print("Flow diagram: docs/images/pipeline-flow.png in the repo.")

# COMMAND ----------
# MAGIC %md ### Documents in the Volume
# MAGIC All source documents sit in the governed Unity Catalog Volume `<catalog>.<schema>.<volume>`.
# MAGIC
# MAGIC | Document | Path in the Volume | Used for |
# MAGIC |---|---|---|
# MAGIC | IFC models (IFC4), one per discipline | `corenet/*.ifc` | Parsed and rule-checked |
# MAGIC | CORENET X submission manifest | `corenet/manifest.json` (mask personal data before landing) | File inventory, linkage check |
# MAGIC | Approved Document PDF | `rulebook/<rulebook_file>` | Source of the rules (parsed) |
# MAGIC | IFC+SG Excel Mapping File | `rulebook/<mapping_file>` (public, CORENET X website) | Which property holds each value |
# MAGIC
# MAGIC Only `corenet/` is watched by the Job's file-arrival trigger, so adding reference documents does not start a run.

# COMMAND ----------
# MAGIC %md ## Install the IFC parser
# MAGIC `ifcopenshell` is the open-source library that reads IFC files. In the Job it comes from the task's
# MAGIC serverless environment, so pip finds it already installed; in interactive runs this cell installs it on the
# MAGIC notebook and on the Spark workers where the Silver parse runs.

# COMMAND ----------
# MAGIC %pip install ifcopenshell==0.9.0

# COMMAND ----------
# Make the newly installed library available to this session (required after %pip).
dbutils.library.restartPython()

# COMMAND ----------
# Parameters (set by the Job; widgets for interactive runs).
import uuid

dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "ifc_compliance", "Schema")
dbutils.widgets.text("volume", "landing", "Volume")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
VOL = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/corenet"  # where submissions land
# Names are passed as parameters (IDENTIFIER), never pasted into the SQL text.
spark.sql("USE CATALOG IDENTIFIER(:catalog)", args={"catalog": CATALOG})
spark.sql("USE SCHEMA IDENTIFIER(:schema)", args={"schema": SCHEMA})
# One ID for this run: every Bronze row written by this run carries it.
RUN_ID = str(uuid.uuid4())

# COMMAND ----------
# MAGIC %md ## Bronze: register the submission's IFC models
# MAGIC Records every model that arrived (path, size, time) with the built-in `binaryFile` reader. Only file
# MAGIC metadata is read here; the models are opened in Silver. Each run appends its rows, so Bronze keeps the
# MAGIC history of every submission; the steps below use this run's rows.

# COMMAND ----------
from pyspark.sql import functions as F

# binaryFile lists the Volume and returns path, size and modification time for each .ifc file.
# The file contents column is not selected, so the models are not read at this step.
bronze = (
    spark.read.format("binaryFile")
    .option("pathGlobFilter", "*.ifc")
    .load(VOL)
    .select(
        "path",
        F.element_at(F.split("path", "/"), -1).alias("file_name"),
        # Discipline from the CORENET X file name: -ARC- = Architectural, -STR- = Structural.
        F.when(F.col("path").contains("-ARC-"), "Architectural")
        .when(F.col("path").contains("-STR-"), "Structural")
        .otherwise("Other")
        .alias("discipline"),
        F.col("length").alias("size_bytes"),
        F.col("modificationTime").alias("modified_at"),
        F.lit(RUN_ID).alias("run_id"),
        F.current_timestamp().alias("ingested_at"),
    )
)
bronze.write.mode("append").option("mergeSchema", "true").saveAsTable("cx_bronze_ifc_files")
spark.sql("""COMMENT ON TABLE cx_bronze_ifc_files IS
  'Bronze: IFC models received in corenet/, one row per model per run (run_id, ingested_at). File metadata only.'""")
# This run's models.
spark.table("cx_bronze_ifc_files").where(F.col("run_id") == RUN_ID).createOrReplaceTempView("received_ifc_files")
display(spark.table("received_ifc_files"))

# COMMAND ----------
# MAGIC %md ## Manifest: ingest the submission manifest alongside the models (personal data masked)
# MAGIC The CORENET X manifest (open-submission.org schema) lists every file in the submission,
# MAGIC which agency section it serves, and its type. Personal data (names, NRIC/FIN, firm,
# MAGIC addresses, signer certificates) is masked before upload. The pipeline uses the file inventory,
# MAGIC the agency routing and the submission header.

# COMMAND ----------
# read_files parses the JSON manifest directly from the Volume (multiLine: the file is pretty-printed).
spark.sql(
    "CREATE OR REPLACE TEMP VIEW manifest_raw AS SELECT * FROM read_files(:path, format => 'json', multiLine => true)",
    args={"path": f"{VOL}/manifest.json"},
)

# Bronze: the manifest as received (personal data masked before upload), plus its header fields.
# Each run appends one row, so earlier manifests are kept.
manifest_header = spark.sql("""
  SELECT sequenceNo AS submission_seq, projectNo AS project_no, gateway, typeCode AS type_code,
         submissionDate AS submission_date, to_json(struct(*)) AS raw_json
  FROM manifest_raw""").withColumns({"run_id": F.lit(RUN_ID), "ingested_at": F.current_timestamp()})
manifest_header.write.mode("append").option("mergeSchema", "true").saveAsTable("cx_bronze_manifest")
spark.sql("""COMMENT ON TABLE cx_bronze_manifest IS
  'Bronze: CORENET X submission manifest as received (personal data masked before upload), one row per run (run_id, ingested_at).'""")

# Silver: one row per attachment, with its section, agency, type and fingerprint (fileHash).
spark.sql("""
  CREATE OR REPLACE TABLE cx_silver_submission_files
  COMMENT 'Silver: every file listed in the current submission manifest, with agency, section, type and fileHash.'
  AS WITH m AS (SELECT sequenceNo, explode(attachments) AS a FROM manifest_raw)
  SELECT sequenceNo AS submission_seq, a.name AS file_name, a.sourcePath AS source_path,
         a.attachmentType AS attachment_type, a.discipline AS discipline,
         a.metadata.typeOfFile[0].value        AS type_of_file,
         a.metadata.typeOfFile[0].displayValue AS type_of_file_label,
         a.metadata.agency[0].displayValue     AS agency,
         a.metadata.agencySubSection[0].displayValue AS agency_subsection,
         a.metadata.isPlan[0].displayValue     AS is_plan,
         a.metadata.fileHash[0].displayValue   AS file_hash
  FROM m""")
print("manifest attachments:", spark.table("cx_silver_submission_files").count())

# Submission header: what this package is (one row).
display(
    spark.sql(
        """
  SELECT submission_seq, project_no, gateway, type_code, submission_date
  FROM cx_bronze_manifest WHERE run_id = :run_id""",
        args={"run_id": RUN_ID},
    )
)

# File inventory routed by agency and submission section (who reviews what), with the
# mix of file types in each section, e.g. "pdf 3, docx 1, xlsx 1" (most common first).
display(
    spark.sql("""
  WITH t AS (
    SELECT agency, source_path AS section,
           lower(substring_index(file_name, '.', -1)) AS file_type, count(*) AS n
    FROM cx_silver_submission_files
    GROUP BY agency, source_path, file_type)
  SELECT agency, section, sum(n) AS files,
         array_join(transform(sort_array(collect_list(struct(-n AS k, file_type, n))),
                              x -> concat(x.file_type, ' ', x.n)), ', ') AS file_types
  FROM t
  GROUP BY agency, section ORDER BY agency, files DESC""")
)

# The BIM models: the only files the pipeline rule-checks (architectural model carries the clause values).
display(
    spark.sql("""
  SELECT file_name, type_of_file_label, agency, source_path AS section
  FROM cx_silver_submission_files WHERE lower(file_name) LIKE '%.ifc'""")
)

# COMMAND ----------
# MAGIC %md ### Check: are the models received the ones the manifest lists?
# MAGIC A submission's manifest names its own BIM models. Matching by file name shows whether
# MAGIC each model we received belongs to that submission, and whether any listed model is missing.

# COMMAND ----------
display(
    spark.sql("""
  WITH listed AS (SELECT file_name, submission_seq FROM cx_silver_submission_files WHERE lower(file_name) LIKE '%.ifc'),
       received AS (SELECT file_name FROM received_ifc_files)
  SELECT coalesce(r.file_name, l.file_name) AS model_file,
         CASE WHEN r.file_name IS NOT NULL AND l.file_name IS NOT NULL THEN 'received and listed in manifest'
              WHEN r.file_name IS NOT NULL THEN 'received, not listed in this manifest'
              ELSE 'listed in manifest, not received' END AS status,
         l.submission_seq
  FROM received r FULL OUTER JOIN listed l ON r.file_name = l.file_name
  ORDER BY status, model_file""")
)

# COMMAND ----------
# MAGIC %md ## Reference: rule library (built from the Approved Document by `01_build_rule_library`)
# MAGIC The rules come from `01_build_rule_library`, which builds them from the Approved Document. Only approved
# MAGIC rules are used: they decide which element types Silver extracts and which checks Gold runs.

# COMMAND ----------
assert spark.catalog.tableExists("cx_ref_rules"), "Run 01_build_rule_library first (it is the Job's first task)."
# Only approved rules are used.
spark.sql("CREATE OR REPLACE TEMP VIEW active_rules AS SELECT * FROM cx_ref_rules WHERE is_active")
assert not spark.table("active_rules").isEmpty(), "No approved rules in cx_ref_rules."
display(
    spark.sql("""SELECT rule_id, clause_ref, rule_name, ifc_class, railing_role, source_pset, property_name,
                            min_mm, max_mm, source_page, doc_version, review_status, clause_text
                     FROM active_rules ORDER BY rule_id""")
)

# COMMAND ----------
# MAGIC %md ## Silver: parse the IFC models into one row per property (no 3D geometry)
# MAGIC Opens each IFC model with `ifcopenshell` and reads every property of the elements the approved rules need
# MAGIC (railings and stair flights): one row per property, with the element's IFC GlobalId and storey.
# MAGIC Only named properties are read, not the 3D shape. Each model is parsed in its own Spark job.

# COMMAND ----------
# SILVER reads the IFC models (the manifest was handled above). It opens each model and,
# for every element of the classes named in the rule library, writes one row per property.
# Only named properties are read, never the 3D shape.
from collections.abc import Iterator

import pandas as pd

# Element classes to extract come from the rule library, so the parse is rule-driven.
TARGET_CLASSES = sorted(r.ifc_class for r in spark.table("active_rules").select("ifc_class").distinct().collect())
print("element classes to extract:", TARGET_CLASSES)

# Output contract for mapInPandas. Our own long ("entity-attribute-value") layout: element
# identity, then one property per row. Column meanings map to IFC concepts:
#   ifc_guid = IfcRoot.GlobalId, element_name = Name, predefined_type = PredefinedType,
#   prop_group = property set (IfcPropertySet / quantity set) name, prop_name = property name.
#   ifc_project_ref = IfcProject.Name, the project identifier written inside the model.
#   unit_to_mm = factor that converts this model's length unit to millimetres.
OUT = (
    "source_file string, discipline string, ifc_schema string, ifc_project_ref string, building_guid string, "
    "storey string, ifc_class string, predefined_type string, ifc_guid string, "
    "element_name string, prop_group string, prop_name string, value_text string, "
    "value_num double, unit_to_mm double"
)
COLS = [c.split()[0] for c in OUT.split(", ")]
BATCH_ROWS = 100_000  # property rows per batch returned to Spark


def parse(it: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
    import gc
    import logging
    import os

    import ifcopenshell
    import ifcopenshell.util.element as E
    import ifcopenshell.util.unit as U

    def num(v):
        if isinstance(v, bool):
            return None  # True/False are flags, not measurements
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    def spatial(el):
        # Walk up the spatial tree: element -> (space) -> storey -> building.
        storey = building = None
        try:
            c = E.get_container(el)
            if c is None and E.get_aggregate(el) is not None:  # e.g. a flight inside an IfcStair
                c = E.get_container(E.get_aggregate(el))
            for _ in range(8):
                if c is None:
                    break
                if storey is None and c.is_a("IfcBuildingStorey"):
                    storey = c
                if c.is_a("IfcBuilding"):
                    building = c
                    break
                c = E.get_aggregate(c) or E.get_container(c)
        except Exception as e:  # keep the element; report it without a storey
            logging.getLogger("ifc_parse").warning("No storey for %s: %s", el.GlobalId, e)
        return (storey.Name if storey else None, building.GlobalId if building else None)

    for pdf in it:
        rows = []
        for _, r in pdf.iterrows():
            local = r["path"].replace("dbfs:/Volumes", "/Volumes")
            try:
                model = ifcopenshell.open(local)
            except Exception as e:  # stop the run: a model that cannot be read must not drop out of the results
                raise RuntimeError(f"Could not open IFC model {local}: {e}") from e
            unit_to_mm = U.calculate_unit_scale(model) * 1000.0  # project length unit -> mm
            projects = model.by_type("IfcProject")  # exactly one per IFC file
            project_ref = projects[0].Name if projects else None
            for cls in TARGET_CLASSES:
                for el in model.by_type(cls):
                    storey, building = spatial(el)
                    base = dict(
                        source_file=os.path.basename(local),
                        discipline=r["discipline"],
                        ifc_schema=model.schema,
                        ifc_project_ref=project_ref,
                        building_guid=building,
                        storey=storey,
                        ifc_class=cls,
                        predefined_type=getattr(el, "PredefinedType", None),
                        ifc_guid=el.GlobalId,
                        element_name=el.Name,
                        unit_to_mm=unit_to_mm,
                    )
                    # get_psets() returns property sets and quantity sets, including those
                    # inherited from the element's type (occurrence values override type values).
                    for grp, props in E.get_psets(el).items():
                        for pn, pv in props.items():
                            if pn == "id":
                                continue
                            rows.append({**base, "prop_group": grp, "prop_name": pn, "value_text": str(pv), "value_num": num(pv)})
                    if len(rows) >= BATCH_ROWS:  # hand rows to Spark in batches to keep memory flat
                        yield pd.DataFrame(rows, columns=COLS)
                        rows = []
            del model
            gc.collect()  # free the model before the next file
        yield pd.DataFrame(rows, columns=COLS)


# Parse one model per Spark job, so each model gets a Python worker to itself (large models need the
# full worker memory). The first model replaces the table; the rest are appended.
models = spark.table("received_ifc_files").select("path", "discipline").orderBy("path").collect()
for i, m in enumerate(models):
    one = spark.createDataFrame([(m.path, m.discipline)], "path string, discipline string")
    writer = one.mapInPandas(parse, schema=OUT).write
    writer = writer.mode("overwrite").option("overwriteSchema", "true") if i == 0 else writer.mode("append")
    writer.saveAsTable("cx_silver_ifc_properties")
    print("parsed", m.path.split("/")[-1])
spark.sql("""COMMENT ON TABLE cx_silver_ifc_properties IS
  'Silver: one row per property of each element the approved rules need, parsed from the IFC models (no 3D geometry).'""")
print("silver rows:", spark.table("cx_silver_ifc_properties").count())
display(
    spark.sql("""SELECT ifc_class, count(distinct ifc_guid) elements, count(*) property_rows
  FROM cx_silver_ifc_properties GROUP BY ifc_class ORDER BY ifc_class""")
)

# COMMAND ----------
# MAGIC %md ## Silver: one row per element (cleaned, units in mm, railing role, submission key)
# MAGIC Turns the property rows into one row per element, with the values the rules need in millimetres. An empty
# MAGIC value is kept as missing, each railing is marked guardrail or handrail, and each element is tied to its submission.

# COMMAND ----------
# SILVER (elements): one row per element. Each value is read from the property set the IFC+SG Excel
# Mapping File names for it (railing height: SGPset_RailingDimension; tread and riser: Pset_StairFlightCommon).
# A value of 0 in the regulatory set means "not filled in", so it is treated as missing,
# never replaced by a generic default. The generic Pset value is kept alongside for review.
# Railing role: IFC PredefinedType (HANDRAIL / GUARDRAIL) when the model sets it; otherwise
# the element name (stair, spiral and step rails are handrails).
spark.sql("""
CREATE OR REPLACE TABLE cx_silver_elements AS
WITH m AS (   -- link each model to the submission whose manifest lists it (by file name)
  SELECT file_name, max(submission_seq) AS submission_seq FROM cx_silver_submission_files GROUP BY file_name
),
p AS (
SELECT source_file, discipline, ifc_project_ref, building_guid, storey, ifc_class, ifc_guid, element_name, predefined_type,
  round(max(CASE WHEN prop_group='SGPset_RailingDimension' AND prop_name='Height'      THEN nullif(value_num,0)*unit_to_mm END),1) AS height_mm,
  round(max(CASE WHEN prop_group='Pset_RailingCommon'      AND prop_name='Height'      THEN nullif(value_num,0)*unit_to_mm END),1) AS height_mm_generic,
  round(max(CASE WHEN prop_group='Pset_StairFlightCommon'  AND prop_name='TreadLength' THEN nullif(value_num,0)*unit_to_mm END),1) AS tread_mm,
  round(max(CASE WHEN prop_group='Pset_StairFlightCommon'  AND prop_name='RiserHeight' THEN nullif(value_num,0)*unit_to_mm END),1) AS riser_mm,
  max(CASE WHEN prop_group LIKE 'SGPset%' AND prop_name='TypeOfBarrier'     THEN value_text END) AS type_of_barrier,
  max(CASE WHEN prop_group LIKE 'SGPset%' AND prop_name='ExternalReference' THEN value_text END) AS sg_rule_group,
  max(CASE WHEN prop_group LIKE 'SGPset%' AND prop_name='SafetyBarrier'     THEN value_text END) AS safety_barrier,
  CASE WHEN ifc_class <> 'IfcRailing' THEN NULL
       WHEN predefined_type = 'HANDRAIL' THEN 'handrail'
       WHEN predefined_type IN ('GUARDRAIL','BALUSTRADE') THEN 'guardrail'
       WHEN lower(element_name) RLIKE 'stair|spiral|step' THEN 'handrail'
       ELSE 'guardrail' END AS railing_role,
  CASE WHEN ifc_class <> 'IfcRailing' THEN NULL
       WHEN predefined_type IN ('HANDRAIL','GUARDRAIL','BALUSTRADE') THEN 'PredefinedType'
       ELSE 'element name' END AS railing_role_source
FROM cx_silver_ifc_properties
GROUP BY source_file, discipline, ifc_project_ref, building_guid, storey, ifc_class, ifc_guid, element_name, predefined_type
)
-- submission_key: the manifest's submission number when the model is listed in a manifest,
-- otherwise the project identifier inside the model. Element key = (submission_key, source_file, ifc_guid).
SELECT m.submission_seq, coalesce(m.submission_seq, concat('model:', p.ifc_project_ref)) AS submission_key, p.*
FROM p LEFT JOIN m ON m.file_name = p.source_file
""")
spark.sql("""COMMENT ON TABLE cx_silver_elements IS
  'Silver: one row per IFC element, cleaned and enriched. Regulatory values (IFC-SG) in mm, 0 treated as missing, railing role, submission key.'""")
print("elements:", spark.table("cx_silver_elements").count())

# Coverage of the values each rule needs, within that rule's own scope
# (guardrails for the barrier rule, handrails for the handrail rule).
display(
    spark.sql("""
  SELECT r.clause_ref, r.element_type, count(*) AS elements_in_scope,
         count(v.ifc_guid) AS with_property,
         count(CASE WHEN v.value_num > 0 THEN 1 END) AS with_value,
         count(*) - count(CASE WHEN v.value_num > 0 THEN 1 END) AS value_missing
  FROM active_rules r
  JOIN cx_silver_elements e
    ON e.ifc_class = r.ifc_class AND (r.railing_role IS NULL OR e.railing_role = r.railing_role)
  LEFT JOIN cx_silver_ifc_properties v
    ON v.ifc_guid = e.ifc_guid AND v.prop_group = r.source_pset AND v.prop_name = r.property_name
  GROUP BY r.clause_ref, r.element_type ORDER BY r.clause_ref""")
)


# COMMAND ----------
# MAGIC %md ## Gold: apply the building-code rules, with trace-back to each element
# MAGIC Checks every element against each approved rule in its scope (barrier rule → guardrails, tread rule → stair
# MAGIC flights, handrail rule → handrails). Each check gets a status: compliant, breach, set aside, or value missing.

# COMMAND ----------
# GOLD: apply every rule row to every element in its scope (rule-driven, no per-clause code).
spark.sql("""
CREATE OR REPLACE TABLE cx_gold_compliance_results AS
WITH v AS (
  SELECT ifc_guid, prop_group, prop_name, round(nullif(value_num,0)*unit_to_mm,1) AS val
  FROM cx_silver_ifc_properties WHERE value_num IS NOT NULL
),
alt AS (   -- what other property sets say for the same property (for officer review)
  SELECT v.ifc_guid, v.prop_name,
         concat_ws('; ', collect_list(concat(v.prop_group, '=', coalesce(cast(v.val AS STRING), 'empty')))) AS other_values
  FROM v JOIN (SELECT DISTINCT property_name, source_pset FROM active_rules) r
    ON v.prop_name = r.property_name AND v.prop_group <> r.source_pset
  GROUP BY v.ifc_guid, v.prop_name
),
checked AS (
  SELECT r.rule_id, r.element_type, r.source_pset, r.property_name, r.min_mm, r.max_mm, r.review_min_mm,
         e.submission_key, e.submission_seq, e.ifc_project_ref, e.source_file, e.building_guid, e.storey, e.ifc_guid, e.element_name, e.railing_role,
         e.railing_role_source, e.type_of_barrier, e.sg_rule_group, v.val AS metric_mm
  FROM cx_silver_elements e
  JOIN active_rules r
    ON e.ifc_class = r.ifc_class AND (r.railing_role IS NULL OR e.railing_role = r.railing_role)
  LEFT JOIN v
    ON v.ifc_guid = e.ifc_guid AND v.prop_group = r.source_pset AND v.prop_name = r.property_name
)
SELECT c.rule_id, c.submission_key, c.submission_seq, c.ifc_project_ref, c.source_file, c.building_guid, c.storey, c.ifc_guid, c.element_name, c.element_type,
       c.metric_mm, c.type_of_barrier, c.sg_rule_group, c.railing_role, c.railing_role_source,
       c.source_pset,
       CASE WHEN c.metric_mm IS NULL THEN NULL
            ELSE c.metric_mm >= coalesce(c.min_mm, c.metric_mm) AND c.metric_mm <= coalesce(c.max_mm, c.metric_mm)
       END AS is_compliant,
       CASE WHEN c.metric_mm IS NULL THEN 'value missing'
            WHEN c.metric_mm >= coalesce(c.min_mm, c.metric_mm) AND c.metric_mm <= coalesce(c.max_mm, c.metric_mm) THEN 'compliant'
            WHEN c.review_min_mm IS NOT NULL AND c.metric_mm < c.review_min_mm THEN 'set aside'
            ELSE 'breach' END AS value_status,
       a.other_values
FROM checked c
LEFT JOIN alt a ON a.ifc_guid = c.ifc_guid AND a.prop_name = c.property_name
""")
spark.sql("""COMMENT ON TABLE cx_gold_compliance_results IS
  'One row per element checked against one rule. value_status: compliant, breach, set aside (below review threshold, e.g. kerb rails), or value missing (regulatory property empty). is_compliant is NULL when the value is missing.'""")
print("compliance rows:", spark.table("cx_gold_compliance_results").count())

# A sample of the checks (2 per rule and result) to show how each outcome looks.
# The full counts are in the Summary cell; every breach and missing value is in Findings to review.
display(
    spark.sql("""
  SELECT r.clause_ref, c.element_type, c.value_status AS result, c.storey, c.element_name,
         c.metric_mm AS measured_mm, r.min_mm, r.max_mm, c.ifc_guid AS trace_to_element
  FROM (SELECT *, row_number() OVER (PARTITION BY rule_id, value_status ORDER BY metric_mm, ifc_guid) AS n
        FROM cx_gold_compliance_results) c
  JOIN active_rules r USING (rule_id)
  WHERE c.n <= 2
  ORDER BY r.clause_ref, c.value_status""")
)

# COMMAND ----------
# MAGIC %md ## Gold: metric view (governed measures for the dashboard and Genie)
# MAGIC Each measure is defined once here, and the dashboard and Genie both read it. The compliance rate counts
# MAGIC measured elements only (elements with a missing value are reported separately), and breaches to review
# MAGIC leave out the kerb rails that were set aside (all breaches are still counted in "Breaches raw").


# COMMAND ----------
# The YAML needs full table names; each name part is quoted, so only an exact name can appear.
def quoted(*parts):
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


spark.sql(f"""
CREATE OR REPLACE VIEW cx_gold_compliance_metrics
WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "IFC compliance measures over cx_gold_compliance_results"
source: "{quoted(CATALOG, SCHEMA, "cx_gold_compliance_results")}"
joins:
  - name: rules
    source: "{quoted(CATALOG, SCHEMA, "cx_ref_rules")}"
    'on': source.rule_id = rules.rule_id
    rely:
      at_most_one_match: true
fields:
  - name: clause_label
    expr: concat(rules.clause_ref, ' ', rules.rule_name)
    comment: "Clause reference and name, e.g. H.3.2.1 Safety barrier minimum height"
  - name: clause_ref
    expr: rules.clause_ref
  - name: element_type
    expr: source.element_type
  - name: storey
    expr: source.storey
  - name: status
    expr: |-
      CASE source.value_status WHEN 'compliant' THEN 'Compliant' WHEN 'breach' THEN 'Breach'
        WHEN 'set aside' THEN 'Set aside' ELSE 'Value missing' END
    comment: "Compliant, Breach, Set aside (below review threshold) or Value missing"
  - name: submission_key
    expr: source.submission_key
measures:
  - name: Elements checked
    expr: COUNT(1)
  - name: Compliant
    expr: SUM(CASE WHEN source.value_status = 'compliant' THEN 1 ELSE 0 END)
  - name: Breaches raw
    expr: SUM(CASE WHEN source.value_status IN ('breach', 'set aside') THEN 1 ELSE 0 END)
    comment: "Every element below the threshold, including kerb rails that are set aside"
  - name: Breaches to review
    expr: SUM(CASE WHEN source.value_status = 'breach' THEN 1 ELSE 0 END)
  - name: Set aside
    expr: SUM(CASE WHEN source.value_status = 'set aside' THEN 1 ELSE 0 END)
  - name: Value missing
    expr: SUM(CASE WHEN source.value_status = 'value missing' THEN 1 ELSE 0 END)
  - name: Compliance rate
    expr: SUM(CASE WHEN source.value_status = 'compliant' THEN 1 ELSE 0 END) / NULLIF(SUM(CASE WHEN source.value_status <> 'value missing' THEN 1 ELSE 0 END), 0)
    comment: "Share of measured elements that comply. Elements with a missing value are excluded."
$$""")

# The whole building, from the governed measures (the Summary below breaks this down per clause).
display(
    spark.sql("""
  SELECT MEASURE(`Elements checked`) AS elements_checked, MEASURE(`Compliant`) AS compliant,
         MEASURE(`Breaches raw`) AS breaches_raw, MEASURE(`Breaches to review`) AS breaches_to_review,
         MEASURE(`Set aside`) AS set_aside, MEASURE(`Value missing`) AS value_missing,
         round(MEASURE(`Compliance rate`), 3) AS compliance_rate
  FROM cx_gold_compliance_metrics""")
)

# COMMAND ----------
# MAGIC %md ## Summary: rule results per clause (read from the metric view)
# MAGIC Results per clause, from the same governed measures the dashboard and Genie use.

# COMMAND ----------
display(
    spark.sql("""
SELECT clause_label,
       MEASURE(`Elements checked`)   AS elements_checked,
       MEASURE(`Compliant`)          AS compliant,
       MEASURE(`Breaches to review`) AS breaches_to_review,
       MEASURE(`Set aside`)          AS set_aside,
       MEASURE(`Value missing`)      AS value_missing,
       MEASURE(`Compliance rate`)    AS compliance_rate
FROM cx_gold_compliance_metrics
GROUP BY clause_label ORDER BY clause_label""")
)

# COMMAND ----------
# MAGIC %md ## Drill down: where the results are, and which elements
# MAGIC Breaks each number in the Summary down by storey, then lists every check element by element. Filter the
# MAGIC second table by `result` (for example "compliant" or "set aside") to see exactly which elements make up a count.

# COMMAND ----------
# By storey, from the governed measures.
display(
    spark.sql("""
SELECT clause_label, storey,
       MEASURE(`Compliant`)          AS compliant,
       MEASURE(`Breaches to review`) AS breaches_to_review,
       MEASURE(`Set aside`)          AS set_aside,
       MEASURE(`Value missing`)      AS value_missing
FROM cx_gold_compliance_metrics
GROUP BY clause_label, storey
ORDER BY clause_label, storey""")
)

# COMMAND ----------
# Every check, one row per element and rule. Filter by result to see the elements behind each count.
display(
    spark.sql("""
SELECT r.clause_ref, c.element_type, c.value_status AS result, c.storey, c.element_name,
       c.metric_mm AS measured_mm, r.min_mm, r.max_mm, c.ifc_guid AS trace_to_element
FROM cx_gold_compliance_results c JOIN active_rules r USING (rule_id)
ORDER BY r.clause_ref, c.value_status, c.storey, c.metric_mm""")
)

# COMMAND ----------
# MAGIC %md Findings to review, with trace-back to the exact IFC element. `other_values` shows what the generic property sets hold, which matters when the regulatory value is missing.

# COMMAND ----------
display(
    spark.sql("""
SELECT element_type, value_status, storey, element_name, metric_mm, other_values, ifc_guid AS trace_to_element
FROM cx_gold_compliance_results
WHERE value_status IN ('breach','value missing')
ORDER BY element_type, value_status, metric_mm""")
)
