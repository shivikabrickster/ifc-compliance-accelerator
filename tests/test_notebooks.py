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
