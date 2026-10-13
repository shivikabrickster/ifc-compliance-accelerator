"""Shared helpers: load functions from the Databricks source notebooks so they can be unit tested locally."""

import ast
from pathlib import Path

NOTEBOOKS = Path(__file__).resolve().parents[1] / "src" / "notebooks"


def notebook_code(name: str) -> str:
    """Python code of a Databricks source notebook, without markdown and magic cells."""
    lines = (NOTEBOOKS / name).read_text().splitlines()
    return "\n".join(line for line in lines if not line.startswith("# MAGIC"))


def load_definitions(name: str, names: set[str]) -> dict:
    """Execute the imports plus the named top-level assignments and functions from a notebook."""
    tree = ast.parse(notebook_code(name))
    keep = [
        n
        for n in tree.body
        if isinstance(n, (ast.Import, ast.ImportFrom))
        and "pyspark" not in (getattr(n, "module", None) or n.names[0].name)
        or (isinstance(n, ast.FunctionDef) and n.name in names)
        or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) in names for t in n.targets))
    ]
    ns: dict = {}
    exec(compile(ast.Module(body=keep, type_ignores=[]), name, "exec"), ns)
    return ns
