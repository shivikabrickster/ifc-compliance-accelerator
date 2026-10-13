"""Generate a small synthetic CORENET X style submission for trying the accelerator.

Creates, in the output folder:
  SAMPLE-ARC-0001.ifc  IFC4 model: railings (pass, breach, empty value, bump rail), stair flights,
                       and one RC kerb slab with a bump rail on top (simple 3D boxes for the kerb check)
  manifest.json        manifest with the fields the pipeline reads; no personal data

Everything is invented. Upload both files to /Volumes/<catalog>/<schema>/<volume>/corenet/.
Usage: python fixtures/generate_sample_data.py [output_dir]
"""

import hashlib
import json
import sys
from pathlib import Path

import ifcopenshell
import ifcopenshell.api as api
import numpy as np


def build_ifc(path: Path) -> None:
    f = ifcopenshell.file(schema="IFC4")
    project = api.run("root.create_entity", f, ifc_class="IfcProject", name="SAMPLE-PROJECT")
    api.run("unit.assign_unit", f, units=[api.run("unit.add_si_unit", f, unit_type="LENGTHUNIT", prefix="MILLI")])
    site = api.run("root.create_entity", f, ifc_class="IfcSite", name="Sample site")
    building = api.run("root.create_entity", f, ifc_class="IfcBuilding", name="Block 1")
    api.run("aggregate.assign_object", f, relating_object=project, products=[site])
    api.run("aggregate.assign_object", f, relating_object=site, products=[building])
    model3d = api.run("context.add_context", f, context_type="Model")
    body = api.run("context.add_context", f, context_type="Model", context_identifier="Body", target_view="MODEL_VIEW", parent=model3d)
    storeys = []
    for name, elevation in (("1ST STOREY_FFL", 0.0), ("2ND STOREY_FFL", 4000.0)):
        s = api.run("root.create_entity", f, ifc_class="IfcBuildingStorey", name=name)
        s.Elevation = elevation
        api.run("aggregate.assign_object", f, relating_object=building, products=[s])
        storeys.append(s)

    def box(el, x, y, z, length, width, height):
        """Simple extruded box (mm) placed at x, y, z: enough shape for bounding-box checks."""
        rep = api.run(
            "geometry.add_wall_representation", f, context=body, length=length / 1000.0, height=height / 1000.0, thickness=width / 1000.0
        )
        api.run("geometry.assign_representation", f, product=el, representation=rep)
        m = np.eye(4)
        m[:3, 3] = (x / 1000.0, y / 1000.0, z / 1000.0)
        api.run("geometry.edit_object_placement", f, product=el, matrix=m, is_si=True)

    def element(ifc_class, name, storey, psets, predefined_type=None, shape=None, type_name=None):
        el = api.run("root.create_entity", f, ifc_class=ifc_class, name=name, predefined_type=predefined_type)
        api.run("spatial.assign_container", f, relating_structure=storey, products=[el])
        for pset_name, props in psets.items():
            api.run("pset.edit_pset", f, pset=api.run("pset.add_pset", f, product=el, name=pset_name), properties=props)
        if type_name:
            t = api.run("root.create_entity", f, ifc_class=f"{ifc_class}Type", name=type_name)
            api.run("type.assign_type", f, related_objects=[el], relating_type=t)
        if shape:
            box(el, *shape)
        return el

    # Railings: SGPset_RailingDimension.Height is the regulatory value; 0 means "not filled in".
    # Pset_RailingCommon.Height = 1219.2 mm (4 ft) mimics a generic authoring-tool default; the pipeline never uses it.
    for i, (h, label) in enumerate([(1100.0, "Balcony"), (1000.0, "Corridor"), (900.0, "Roof edge"), (0.0, "Planter edge")]):
        st = storeys[i % 2]
        element(
            "IfcRailing",
            f"Railing:{label}:{i}",
            st,
            {"SGPset_RailingDimension": {"Height": h}, "Pset_RailingCommon": {"Height": 1219.2}},
            predefined_type="GUARDRAIL",
            shape=(i * 3000.0, 0.0, st.Elevation, 2000.0, 50.0, h or 1219.2),
        )
    # An RC kerb slab, with a short bump rail standing on its top surface.
    element("IfcSlab", "Floor:RC KERB 150:1", storeys[0], {}, type_name="Floor:RC KERB 150", shape=(0.0, 5000.0, 0.0, 3000.0, 200.0, 150.0))
    element(
        "IfcRailing",
        "Railing:Floor Mounted Bump Rail:4",
        storeys[0],
        {"SGPset_RailingDimension": {"Height": 150.0}, "Pset_RailingCommon": {"Height": 1219.2}},
        predefined_type="GUARDRAIL",
        shape=(500.0, 5050.0, 150.0, 2000.0, 50.0, 150.0),
    )
    element(
        "IfcRailing",
        "Railing:Staircase Rail:9",
        storeys[0],
        {"SGPset_RailingDimension": {"Height": 900.0}},
        predefined_type="HANDRAIL",
        shape=(0.0, 9000.0, 0.0, 3000.0, 50.0, 900.0),
    )
    # Stair flights: Pset_StairFlightCommon.TreadLength / RiserHeight.
    for i, (tread, riser) in enumerate([(280.0, 160.0), (250.0, 175.0)]):
        element("IfcStairFlight", f"Stair:Flight:{i}", storeys[i], {"Pset_StairFlightCommon": {"TreadLength": tread, "RiserHeight": riser}})
    f.write(str(path))


def build_manifest(path: Path, ifc_path: Path) -> None:
    digest = hashlib.sha256(ifc_path.read_bytes()).hexdigest()

    def attachment(name, agency, section, file_type, label, is_plan, file_hash):
        return {
            "name": name,
            "sourcePath": section,
            "attachmentType": "FILE",
            "discipline": "ARC",
            "metadata": {
                "typeOfFile": [{"value": file_type, "displayValue": label}],
                "agency": [{"displayValue": agency}],
                "agencySubSection": [{"displayValue": section}],
                "isPlan": [{"displayValue": is_plan}],
                "fileHash": [{"displayValue": file_hash}],
            },
        }

    manifest = {
        "sequenceNo": "SAMPLE-0001",
        "projectNo": "SAMPLE-PROJECT",
        "gateway": "Design",
        "typeCode": "NEW",
        "submissionDate": "2026-01-01",
        "attachments": [
            attachment(ifc_path.name, "ALL", "BIM models", "IFC", "BIM model", "Yes", digest),
            attachment("listed-not-received-STR-0001.ifc", "ALL", "BIM models", "IFC", "BIM model", "Yes", "n/a"),
            attachment("fire-safety-report.pdf", "SCDF", "Fire safety", "PDF", "Report", "No", "n/a"),
        ],
    }
    path.write_text(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "fixtures/sample")
    out.mkdir(parents=True, exist_ok=True)
    ifc = out / "SAMPLE-ARC-0001.ifc"
    build_ifc(ifc)
    build_manifest(out / "manifest.json", ifc)
    print(f"wrote {ifc} and {out / 'manifest.json'}")
