"""Configuration checks that run without a workspace: portability of the dashboard and Genie Agent,
job parameters wired to notebook widgets, and no workspace-specific values in the repository."""

import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = json.loads((ROOT / "src/dashboards/ifc_compliance.lvdash.json").read_text())
GENIE = yaml.safe_load((ROOT / "resources/genie/ifc_compliance.genie.yml").read_text())
SPACE = GENIE["resources"]["genie_spaces"]["ifc_compliance_genie"]["serialized_space"]


def test_dashboard_datasets_follow_bundle_catalog_and_schema():
    for ds in DASHBOARD["datasets"]:
        assert "asset_name" not in ds, f"{ds['name']}: asset_name pins a catalog and schema"
        assert "catalog" not in ds and "schema" not in ds, f"{ds['name']}: set by dataset_catalog / dataset_schema"
        sql = "".join(ds.get("queryLines", []))
        assert not re.search(r"\b\w+\.\w+\.cx_\w+", sql), f"{ds['name']}: fully qualified table name"


def test_dashboard_widget_fields_use_dataset_columns():
    sql = {ds["name"]: "".join(ds.get("queryLines", [])) for ds in DASHBOARD["datasets"]}
    for page in DASHBOARD["pages"]:
        for item in page["layout"]:
            for q in item["widget"].get("queries", []):
                name = q["query"].get("datasetName")
                if name != "ds_metrics":
                    continue
                for field in q["query"]["fields"]:
                    assert "MEASURE(" not in field["expression"], "ds_metrics already applies MEASURE()"
                    for col in re.findall(r"`(\w+)`", field["expression"]):
                        assert re.search(rf"\b{col}\b", sql[name]), f"{item['widget']['name']}: {col} not produced by {name}"


def test_dashboard_has_no_workspace_ids():
    text = json.dumps(DASHBOARD)
    assert "overrideId" not in text
    assert not re.search(r"cloud\.databricks\.com|azuredatabricks\.net", text)


def test_genie_tables_use_bundle_variables_and_are_sorted():
    ids = [t["identifier"] for t in SPACE["data_sources"]["tables"]]
    assert ids == sorted(ids)
    assert all(i.startswith("${var.catalog}.${var.schema}.") for i in ids)


def test_genie_ids_are_unique_32_hex():
    items = (
        SPACE["config"].get("sample_questions", [])
        + SPACE["instructions"].get("example_question_sqls", [])
        + SPACE["instructions"].get("text_instructions", [])
    )
    ids = [i["id"] for i in items]
    assert len(ids) == len(set(ids))
    assert all(re.fullmatch(r"[0-9a-f]{32}", i) for i in ids)
    assert len(SPACE["instructions"].get("text_instructions", [])) <= 1


@pytest.mark.parametrize("job_file", sorted((ROOT / "resources").glob("*.job.yml")))
def test_every_job_parameter_is_read_by_a_notebook(job_file):
    # Job parameters reach every task; each one must be read by at least one task's notebook widget.
    jobs = yaml.safe_load(job_file.read_text())["resources"]["jobs"]
    for job in jobs.values():
        params = {p["name"] for p in job.get("parameters", [])}
        widgets = set()
        for task in job["tasks"]:
            nb = (job_file.parent / task["notebook_task"]["notebook_path"]).resolve()
            widgets |= set(re.findall(r'dbutils\.widgets\.\w+\("(\w+)"', nb.read_text()))
        assert params <= widgets, f"{job_file.name}: parameters no notebook reads: {params - widgets}"


def test_no_workspace_specific_values_in_repo():
    pattern = re.compile(
        r"https://[\w.-]+\.(cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)"
        r"|/Workspace/Users/[^$<\s]+@|dapi[0-9a-f]{16,}"
    )
    hits = []
    for p in ROOT.rglob("*"):
        if p.is_file() and ".git" not in p.parts and p.suffix in {".py", ".yml", ".yaml", ".json", ".md", ".toml", ".mmd"}:
            hits += [f"{p.relative_to(ROOT)}: {m.group(0)}" for m in pattern.finditer(p.read_text(errors="ignore"))]
    assert not hits, hits


def test_prod_jobs_alert_on_failure():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    prod_jobs = bundle["targets"]["prod"]["resources"]["jobs"]
    for job_file in (ROOT / "resources").glob("*.job.yml"):
        for key in yaml.safe_load(job_file.read_text())["resources"]["jobs"]:
            assert prod_jobs[key]["email_notifications"]["on_failure"] == ["${var.failure_email}"]
