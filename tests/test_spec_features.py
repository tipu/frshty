from pathlib import Path

import pytest

parser = pytest.importorskip("gherkin.parser")

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "spec"
FEATURES = sorted(SPEC.rglob("*.feature"))


def _scenarios(children):
    for child in children:
        if "scenario" in child:
            yield child["scenario"]
        if "rule" in child:
            yield from _scenarios(child["rule"]["children"])


def test_spec_has_features():
    assert len(FEATURES) >= 30


@pytest.mark.parametrize("path", FEATURES, ids=lambda p: str(p.relative_to(SPEC)))
def test_feature_file_shape(path):
    document = parser.Parser().parse(path.read_text())
    assert not document["comments"], f"{path.name}: comment lines"
    feature = document["feature"]
    scenarios = list(_scenarios(feature["children"]))
    assert scenarios, f"{path.name}: no scenario"
    for scenario in scenarios:
        assert scenario["steps"], f"{path.name}: {scenario['name']} has no step"
        if scenario["keyword"] in ("Scenario Outline", "Scenario Template"):
            assert scenario["examples"], f"{path.name}: {scenario['name']} has no Examples"
        for examples in scenario["examples"]:
            assert examples.get("tableBody"), f"{path.name}: {scenario['name']} has an empty Examples table"
    sources = [line.strip() for line in feature["description"].splitlines() if line.strip().startswith("Source:")]
    assert len(sources) == 1, f"{path.name}: the feature description names its sources in one Source: line"
    for ref in sources[0].removeprefix("Source:").split(","):
        ref = ref.strip()
        assert ref and (ROOT / ref).exists(), f"{path.name}: missing source {ref}"
