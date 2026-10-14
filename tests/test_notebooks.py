"""Static checks on the notebooks: valid Python, parameters instead of hard-coded workspace values."""

import ast
import re

import pytest
from conftest import NOTEBOOKS, notebook_code

NOTEBOOK_FILES = sorted(p.name for p in NOTEBOOKS.glob("*.py"))


@pytest.mark.parametrize("name", NOTEBOOK_FILES)
def test_notebook_is_valid_python(name):
    ast.parse(notebook_code(name))


@pytest.mark.parametrize("name", NOTEBOOK_FILES)
def test_notebook_reads_catalog_and_schema_from_parameters(name):
    code = notebook_code(name)
    assert 'dbutils.widgets.get("catalog")' in code
    assert 'dbutils.widgets.get("schema")' in code
    # No literal three-level names: tables resolve through USE CATALOG / USE SCHEMA or {CATALOG}.{SCHEMA}.
    assert not re.search(r'CATALOG\s*=\s*"[^"]+"', code)


@pytest.mark.parametrize("name", NOTEBOOK_FILES)
def test_sql_takes_values_as_parameters(name):
    # Values and names reach SQL through args= / IDENTIFIER(:name), not f-strings. The metric view YAML is the one
    # exception: it needs full table names, built from quoted name parts.
    tree = ast.parse(notebook_code(name))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "sql" and node.args:
            arg = node.args[0]
            if isinstance(arg, ast.JoinedStr):
                text = "".join(v.value for v in arg.values if isinstance(v, ast.Constant))
                assert "WITH METRICS" in text, f"{name}:{node.lineno}: f-string SQL"
