"""Unit test for the IFC property parse in 02_check_submission, on a small IFC model built in memory."""

import ifcopenshell
import ifcopenshell.api
import pandas as pd
import pytest
from conftest import load_definitions


def build_ifc(path):
    f = ifcopenshell.file(schema="IFC4")
    project = ifcopenshell.api.run("root.create_entity", f, ifc_class="IfcProject", name="TEST-PROJECT")
    length = ifcopenshell.api.run("unit.add_si_unit", f, unit_type="LENGTHUNIT", prefix="MILLI")
    ifcopenshell.api.run("unit.assign_unit", f, units=[length])
    site = ifcopenshell.api.run("root.create_entity", f, ifc_class="IfcSite", name="Site")
    building = ifcopenshell.api.run("root.create_entity", f, ifc_class="IfcBuilding", name="Block 1")
    storey = ifcopenshell.api.run("root.create_entity", f, ifc_class="IfcBuildingStorey", name="2ND STOREY_FFL")
    ifcopenshell.api.run("aggregate.assign_object", f, relating_object=project, products=[site])
    ifcopenshell.api.run("aggregate.assign_object", f, relating_object=site, products=[building])
    ifcopenshell.api.run("aggregate.assign_object", f, relating_object=building, products=[storey])
    rail = ifcopenshell.api.run("root.create_entity", f, ifc_class="IfcRailing", name="Railing:Balcony:1", predefined_type="GUARDRAIL")
    ifcopenshell.api.run("spatial.assign_container", f, relating_structure=storey, products=[rail])
    pset = ifcopenshell.api.run("pset.add_pset", f, product=rail, name="SGPset_RailingDimension")
    ifcopenshell.api.run("pset.edit_pset", f, pset=pset, properties={"Height": 1100.0})
    f.write(str(path))
    return rail.GlobalId, building.GlobalId


def test_parse_reads_regulatory_property_with_storey_and_building(tmp_path):
    path = tmp_path / "TEST-ARC-0001.ifc"
    rail_guid, building_guid = build_ifc(path)

    ns = load_definitions("02_check_submission.py", {"OUT", "COLS", "BATCH_ROWS", "parse"})
    ns["TARGET_CLASSES"] = ["IfcRailing"]
    rows = pd.concat(ns["parse"](iter([pd.DataFrame({"path": [str(path)], "discipline": ["Architectural"]})])))

    height = rows[(rows.prop_group == "SGPset_RailingDimension") & (rows.prop_name == "Height")]
    assert len(height) == 1
    r = height.iloc[0]
    assert r.ifc_guid == rail_guid
    assert r.storey == "2ND STOREY_FFL"
    assert r.building_guid == building_guid
    assert r.ifc_project_ref == "TEST-PROJECT"
    assert r.predefined_type == "GUARDRAIL"
    assert r.value_num == 1100.0
    assert r.unit_to_mm == 1.0  # model in millimetres
    assert list(rows.columns) == ns["COLS"]


def test_parse_stops_on_a_model_it_cannot_open(tmp_path):
    bad = tmp_path / "BROKEN-ARC-0001.ifc"
    bad.write_text("not an IFC file")
    ns = load_definitions("02_check_submission.py", {"OUT", "COLS", "BATCH_ROWS", "parse"})
    ns["TARGET_CLASSES"] = ["IfcRailing"]
    with pytest.raises(RuntimeError, match="Could not open IFC model"):
        list(ns["parse"](iter([pd.DataFrame({"path": [str(bad)], "discipline": ["Architectural"]})])))


def test_parse_returns_rows_in_batches(tmp_path):
    path = tmp_path / "TEST-ARC-0001.ifc"
    build_ifc(path)
    ns = load_definitions("02_check_submission.py", {"OUT", "COLS", "BATCH_ROWS", "parse"})
    ns["TARGET_CLASSES"] = ["IfcRailing"]
    ns["BATCH_ROWS"] = 1
    batches = list(ns["parse"](iter([pd.DataFrame({"path": [str(path)], "discipline": ["Architectural"]})])))
    assert len(batches) >= 2 and all(len(b) <= 1 for b in batches)
