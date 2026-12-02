"""
StreamForge — Day 13 M5 Full Observability Stack Live Docker Tests
Runs against the live Docker Compose stack (`prometheus`, `grafana`, `tempo`,
`otel-collector`, `api`, `consumer`, `generator`).
Verifies:
- Prometheus scrape target health & live collected application/infra metrics
- Grafana provisioned datasources (Prometheus + Tempo) and all 5 dashboards
- End-to-end HTTP X-Correlation-ID & W3C traceparent -> OpenTelemetry Collector -> Tempo trace storage
- Alert rule firing and recovery verification (`ApiUnavailable`)
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

API_URL = os.getenv("STREAMFORGE_API_URL", "http://127.0.0.1:8000")
PROM_URL = os.getenv("PROMETHEUS_URL", "http://127.0.0.1:9090")
GRAFANA_URL = os.getenv("GRAFANA_URL", "http://127.0.0.1:3000")
GRAFANA_USER = os.getenv("GRAFANA_ADMIN_USER", "admin")
GRAFANA_PASS = os.getenv("GRAFANA_ADMIN_PASSWORD", "streamforge_grafana_dev")


def _http_json(url: str, headers: dict[str, str] | None = None, auth_basic: tuple[str, str] | None = None):
    hdrs = dict(headers or {})
    if auth_basic:
        import base64

        token = base64.b64encode(f"{auth_basic[0]}:{auth_basic[1]}".encode("utf-8")).decode("ascii")
        hdrs["Authorization"] = f"Basic {token}"
    req = urllib.request.Request(url, headers=hdrs)
    with urllib.request.urlopen(req, timeout=8.0) as resp:
        return resp.status, {k.lower(): v for k, v in resp.headers.items()}, json.loads(resp.read().decode("utf-8"))


def test_prometheus_targets_and_real_collected_metrics():
    # Wait up to 25s for all 4 core StreamForge Prometheus scrape targets to be UP
    expected_jobs = {"streamforge-api", "streamforge-consumer", "streamforge-producer", "otel-collector"}
    deadline = time.time() + 25.0
    up_jobs = set()
    while time.time() < deadline:
        _, _, payload = _http_json(f"{PROM_URL}/api/v1/targets?state=active")
        targets = payload["data"]["activeTargets"]
        up_jobs = {t["labels"].get("job") for t in targets if t.get("health") == "up"}
        if expected_jobs.issubset(up_jobs):
            break
        time.sleep(2.0)
    assert expected_jobs.issubset(up_jobs), f"Missing UP Prometheus targets: {expected_jobs - up_jobs}"

    # Verify real collected metrics exist from live containers
    for metric_query in (
        "streamforge_http_requests_total",
        "streamforge_producer_events_enqueued_total",
        "streamforge_consumer_events_total",
        "streamforge_consumer_stage_duration_seconds_count",
        "streamforge_postgres_pool_size",
        "streamforge_postgres_up",
        "streamforge_kafka_total_lag",
    ):
        q = urllib.parse.urlencode({"query": metric_query})
        deadline_m = time.time() + 20.0
        results = []
        while time.time() < deadline_m:
            _, _, res = _http_json(f"{PROM_URL}/api/v1/query?{q}")
            results = res["data"]["result"]
            if results:
                break
            time.sleep(1.5)
        assert len(results) > 0, f"Expected live Prometheus time series for {metric_query}"


def test_grafana_provisioned_datasources_and_dashboards():
    auth = (GRAFANA_USER, GRAFANA_PASS)
    st, _, ds_list = _http_json(f"{GRAFANA_URL}/api/datasources", auth_basic=auth)
    assert st == 200
    ds_uids = {d["uid"]: d["type"] for d in ds_list}
    assert ds_uids.get("prometheus") == "prometheus"
    assert ds_uids.get("tempo") == "tempo"

    st, _, search_res = _http_json(f"{GRAFANA_URL}/api/search?type=dash-db", auth_basic=auth)
    assert st == 200
    uids = {item["uid"] for item in search_res}
    expected_uids = {"sf-overview", "sf-pipeline", "sf-kafka", "sf-postgres", "sf-api"}
    assert expected_uids.issubset(uids), f"Missing Grafana dashboards: {expected_uids - uids}"


def test_end_to_end_trace_propagation_reaches_tempo():
    corr = f"sf-e2e-tempo-{int(time.time())}"
    st, hdrs, _ = _http_json(f"{API_URL}/api/v1/metrics/overview", headers={"X-Correlation-ID": corr})
    assert st == 200
    assert hdrs.get("x-correlation-id") == corr
    traceparent = hdrs.get("traceparent", "")
    parts = traceparent.split("-")
    assert len(parts) == 4 and len(parts[1]) == 32
    trace_id = parts[1]

    # Query Tempo via Grafana datasource proxy until BatchSpanProcessor + OTel Collector flush trace
    auth = (GRAFANA_USER, GRAFANA_PASS)
    tempo_url = f"{GRAFANA_URL}/api/datasources/proxy/uid/tempo/api/traces/{trace_id}"
    found = False
    deadline = time.time() + 20.0
    while time.time() < deadline:
        try:
            st_t, _, trace_doc = _http_json(tempo_url, auth_basic=auth)
            if st_t == 200 and trace_doc.get("batches"):
                found = True
                break
        except Exception:
            pass
        time.sleep(1.5)
    assert found, f"Distributed trace {trace_id} did not arrive in Tempo within 20s"


def test_alert_firing_and_recovery_lifecycle():
    # Stop streamforge-api briefly so Prometheus evaluates ApiUnavailable -> firing, then recover
    subprocess.run(["docker", "compose", "stop", "api"], check=True, capture_output=True)
    try:
        firing_seen = False
        deadline = time.time() + 35.0
        while time.time() < deadline:
            _, _, res = _http_json(f"{PROM_URL}/api/v1/alerts")
            alerts = {a["labels"].get("alertname"): a.get("state") for a in res["data"]["alerts"]}
            if alerts.get("ApiUnavailable") == "firing":
                firing_seen = True
                break
            time.sleep(2.0)
        assert firing_seen, "Expected Prometheus alert ApiUnavailable to transition to firing state"
    finally:
        subprocess.run(["docker", "compose", "up", "-d", "--no-build", "--wait", "api"], check=True, capture_output=True)

    # Confirm recovery: ApiUnavailable clears back to inactive/absent
    recovered = False
    deadline_rec = time.time() + 30.0
    while time.time() < deadline_rec:
        _, _, res = _http_json(f"{PROM_URL}/api/v1/alerts")
        alerts = {a["labels"].get("alertname"): a.get("state") for a in res["data"]["alerts"]}
        if alerts.get("ApiUnavailable") != "firing":
            recovered = True
            break
        time.sleep(2.0)
    assert recovered, "Expected Prometheus alert ApiUnavailable to recover after API restart"
