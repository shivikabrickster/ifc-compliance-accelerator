# Databricks notebook source
# MAGIC %md
# MAGIC # IFC compliance: 03 railings on kerbs (3D geometry check)
# MAGIC Uses each element's 3D shape to find which railings stand on, or next to, an RC kerb. The IFC models carry no railing-to-kerb link, so the position comes from geometry.
# MAGIC
# MAGIC | Description | Table | Layer | Source | Databricks feature used |
# MAGIC |---|---|---|---|---|
# MAGIC | 3D bounding box (mm) of every railing and RC kerb slab, with storey and type name | `cx_silver_element_geometry` | Silver | `/Volumes/<catalog>/<schema>/<volume>/corenet/*.ifc`, shapes from the open-source `ifcopenshell` geometry engine | `ifcopenshell` on serverless compute, Delta table |
# MAGIC | One row per railing: kerb it touches, position (on top, base within kerb height, beside), kerb height, barrier result | `cx_gold_railing_kerbs` | Gold | Element geometry + `cx_gold_compliance_results` | Spatial SQL (`ST_MakeEnvelope`, `ST_Buffer`, `ST_Intersects`), Delta table |
# MAGIC
# MAGIC Runs on its own after `02_check_submission`; it reads the same IFC models and adds the kerb position to each railing. Kerbs are the slabs the designer typed as `RC KERB <height>`.

# COMMAND ----------
# MAGIC %md ## Install the IFC parser
# MAGIC `ifcopenshell` includes a geometry engine that turns each element into a 3D shape. In the Job it comes from
# MAGIC the task's serverless environment, so pip finds it already installed; in interactive runs this cell installs it.

# COMMAND ----------
# MAGIC %pip install ifcopenshell==0.9.0

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Parameters (set by the Job; widgets for interactive runs).
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "ifc_compliance", "Schema")
dbutils.widgets.text("volume", "landing", "Volume")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
dbutils.widgets.text("tolerance_mm", "20", "Touching tolerance (mm)")
VOL = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/corenet"
TOL_MM = float(dbutils.widgets.get("tolerance_mm"))  # how close (mm) two shapes must be to count as touching
# Names and values are passed as parameters (IDENTIFIER, :name), never pasted into the SQL text.
spark.sql("USE CATALOG IDENTIFIER(:catalog)", args={"catalog": CATALOG})
spark.sql("USE SCHEMA IDENTIFIER(:schema)", args={"schema": SCHEMA})

# COMMAND ----------
# MAGIC %md ## Silver: 3D bounding box of each railing and kerb
# MAGIC Builds the shape of every `IfcRailing` and every slab typed `RC KERB`, in project coordinates, and keeps
# MAGIC its box: lowest and highest point on each axis, in mm. Shapes are built one at a time on the driver.

# COMMAND ----------
import gc
import os

import ifcopenshell
import ifcopenshell.geom
import ifcopenshell.util.element as E
import numpy as np

GEOM_OUT = (
    "source_file string, ifc_guid string, ifc_class string, type_name string, element_name string, "
    "storey string, x_min double, y_min double, z_min double, x_max double, y_max double, z_max double"
)


def tname(el):
    t = E.get_type(el)
    return t.Name if t is not None and t.Name else ""


def storey_of(el):
    c = E.get_container(el) or (E.get_container(E.get_aggregate(el)) if E.get_aggregate(el) else None)
    return c.Name if c is not None else None


st = ifcopenshell.geom.settings()
st.set("use-world-coords", True)  # one shared coordinate system

# Runs on the driver, one model and one shape at a time: only ~600 small shapes are needed.
rows, no_body = [], 0
for f in spark.read.format("binaryFile").option("pathGlobFilter", "*.ifc").load(VOL).select("path").orderBy("path").collect():
    local = f.path.replace("dbfs:/Volumes", "/Volumes")
    model = ifcopenshell.open(local)
    els = list(model.by_type("IfcRailing")) + [s for s in model.by_type("IfcSlab") if "KERB" in tname(s).upper()]
    for el in els:
        try:
            shape = ifcopenshell.geom.create_shape(st, el)
        except Exception:  # element without a 3D body: counted and reported below
            no_body += 1
            continue
        v = np.array(shape.geometry.verts).reshape(-1, 3) * 1000.0  # engine works in metres
        if not len(v):
            continue
        lo, hi = v.min(0), v.max(0)
        rows.append((os.path.basename(local), el.GlobalId, el.is_a(), tname(el), el.Name, storey_of(el), *map(float, lo), *map(float, hi)))
    print(f"{os.path.basename(local)}: {len(els)} railings and kerbs")
    del model
    gc.collect()
print("elements without a 3D body (not in the check):", no_body)

(spark.createDataFrame(rows, GEOM_OUT).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("cx_silver_element_geometry"))
spark.sql("""COMMENT ON TABLE cx_silver_element_geometry IS
  'Silver: 3D bounding box (mm, project coordinates) of every railing and RC kerb slab, from the ifcopenshell geometry engine.'""")

display(
    spark.sql("""
SELECT source_file, ifc_class, count(*) AS elements,
       round(min(z_max - z_min)) AS min_height_mm, round(max(z_max - z_min)) AS max_height_mm
FROM cx_silver_element_geometry GROUP BY ALL ORDER BY source_file, ifc_class""")
)

# COMMAND ----------
# MAGIC %md ## Gold: which kerb each railing touches
# MAGIC Plan check: the railing's footprint, widened by the tolerance, overlaps the kerb's footprint (`ST_Intersects`).
# MAGIC Height check: where the railing's base sits against the kerb.
# MAGIC
# MAGIC | Position | Meaning |
# MAGIC |---|---|
# MAGIC | on top of kerb | railing base at the kerb's top surface |
# MAGIC | base within kerb height | railing base between the kerb's bottom and top |
# MAGIC | beside kerb | railing base at the kerb's bottom (same floor) |
# MAGIC | no kerb | no kerb touches the railing |
# MAGIC
# MAGIC Boxes are a first pass: an L-shaped or long kerb has a box larger than the kerb, so check the top rows in a viewer by GlobalId.

# COMMAND ----------
spark.sql(
    """
CREATE OR REPLACE TABLE cx_gold_railing_kerbs
COMMENT 'Gold: one row per railing with the RC kerb it touches, its position against the kerb, and the barrier result.'
AS WITH g AS (
  SELECT *, ST_MakeEnvelope(x_min, y_min, x_max, y_max) AS footprint FROM cx_silver_element_geometry
),
pairs AS (
  SELECT r.ifc_guid, k.ifc_guid AS kerb_guid, k.type_name AS kerb_type,
         round(k.z_max - k.z_min) AS kerb_height_mm,
         CASE WHEN abs(r.z_min - k.z_max) <= :tol THEN 'on top of kerb'
              WHEN abs(r.z_min - k.z_min) <= :tol THEN 'beside kerb'
              ELSE 'base within kerb height' END AS position,
         CASE WHEN abs(r.z_min - k.z_max) <= :tol THEN 1
              WHEN abs(r.z_min - k.z_min) <= :tol THEN 3 ELSE 2 END AS rank_key
  FROM g r JOIN g k
    ON  r.ifc_class = 'IfcRailing' AND k.ifc_class = 'IfcSlab'
    AND r.z_min BETWEEN k.z_min - :tol AND k.z_max + :tol
    AND ST_Intersects(ST_Buffer(r.footprint, :tol), k.footprint)
),
best AS (
  SELECT * FROM pairs QUALIFY row_number() OVER (PARTITION BY ifc_guid ORDER BY rank_key, kerb_height_mm DESC) = 1
),
barrier AS (
  SELECT c.ifc_guid, c.value_status AS barrier_result, c.metric_mm AS barrier_height_mm
  FROM cx_gold_compliance_results c JOIN cx_ref_rules r USING (rule_id)
  WHERE r.is_active AND r.element_type = 'Barrier'      -- the approved barrier-height rule(s), whatever their clause
)
SELECT r.source_file, r.storey, r.ifc_guid, r.element_name,
       regexp_replace(r.element_name, ':[0-9]+$', '') AS railing_family,
       round(r.z_max - r.z_min) AS railing_shape_height_mm,
       coalesce(b.position, 'no kerb') AS kerb_position,
       b.kerb_type, b.kerb_height_mm, b.kerb_guid,
       coalesce(x.barrier_result, 'not in barrier check') AS barrier_result, x.barrier_height_mm
FROM g r
LEFT JOIN best b USING (ifc_guid)
LEFT JOIN barrier x USING (ifc_guid)
WHERE r.ifc_class = 'IfcRailing'
""",
    args={"tol": TOL_MM},
)

# Railing families by kerb position, with today's barrier result.
display(
    spark.sql("""
SELECT railing_family, kerb_position, barrier_result, count(*) AS railings
FROM cx_gold_railing_kerbs GROUP BY ALL ORDER BY railing_family, kerb_position, barrier_result""")
)

# COMMAND ----------
# MAGIC %md ## Railings set aside by the barrier check
# MAGIC The barrier check sets aside railings below the review setting. Their kerb position, element by element:

# COMMAND ----------
display(
    spark.sql("""
SELECT kerb_position, kerb_type, count(*) AS railings, round(avg(railing_shape_height_mm)) AS avg_shape_height_mm
FROM cx_gold_railing_kerbs WHERE barrier_result = 'set aside'
GROUP BY ALL ORDER BY railings DESC""")
)
display(
    spark.sql("""
SELECT storey, element_name, railing_shape_height_mm, kerb_position, kerb_type, kerb_height_mm, ifc_guid AS trace_to_element
FROM cx_gold_railing_kerbs WHERE barrier_result = 'set aside'
ORDER BY kerb_position, storey, element_name""")
)
