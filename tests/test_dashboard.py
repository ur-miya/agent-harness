import json
import re
from pathlib import Path

import harness.metrics

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "infra" / "grafana" / "dashboards" / "scheduler.json"


def test_dashboard_is_valid_json_with_unique_panel_ids():
    dash = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    ids = [p["id"] for p in dash["panels"]]
    assert len(ids) == len(set(ids)) and dash["uid"] == "harness-scheduler"
    assert all(p["targets"] for p in dash["panels"])


def test_every_metric_in_the_dashboard_is_exported_by_the_harness():
    dash = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    source = Path(harness.metrics.__file__).read_text(encoding="utf-8")
    used = {name for p in dash["panels"] for t in p["targets"]
            for name in re.findall(r"harness_[a-z_]+", t["expr"])}
    assert used, "the dashboard references no harness metrics"
    missing = sorted(name for name in used if f'"{name}"' not in source)
    assert not missing, f"not defined in harness/metrics.py: {missing}"