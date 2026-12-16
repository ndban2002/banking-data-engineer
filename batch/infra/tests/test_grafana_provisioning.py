import json
from pathlib import Path

import yaml

INFRA_ROOT = Path(__file__).resolve().parents[1]
DATASOURCE = INFRA_ROOT / "grafana" / "provisioning" / "datasources" / "clickhouse.yaml"
PROVIDER = INFRA_ROOT / "grafana" / "provisioning" / "dashboards" / "dashboards.yaml"
DASHBOARD = INFRA_ROOT / "grafana" / "dashboards" / "daily_merchant_performance.json"


def test_grafana_provisioning_and_dashboard_queries_are_consistent():
    datasource_cfg = yaml.safe_load(DATASOURCE.read_text(encoding="utf-8"))
    [ds] = datasource_cfg["datasources"]
    assert ds["type"] == "grafana-clickhouse-datasource"
    assert ds["uid"] == "banking-clickhouse"
    assert ds["jsonData"]["host"] == "clickhouse"
    assert ds["jsonData"]["port"] == 9000

    provider_cfg = yaml.safe_load(PROVIDER.read_text(encoding="utf-8"))
    [provider] = provider_cfg["providers"]
    assert provider["options"]["path"] == "/etc/grafana/dashboards"

    raw_text = DASHBOARD.read_text(encoding="utf-8")
    assert '" suffix:' not in raw_text
    dashboard = json.loads(raw_text)
    assert dashboard["uid"] == "banking-daily-merchant-m5"
    assert dashboard["timezone"] == "Asia/Ho_Chi_Minh"
    [variable] = dashboard["templating"]["list"]
    assert variable["name"] == "serving_db"
    assert "daily_merchant_performance" in variable["query"]

    panels = dashboard["panels"]
    assert len(panels) >= 10
    for panel in panels:
        [target] = panel["targets"]
        assert target["datasource"]["uid"] == ds["uid"]
        assert "`${serving_db:raw}`." in target["rawSql"]
