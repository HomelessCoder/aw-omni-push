"""Tests for aw_omni_push. Run: python3 -m unittest -v test_aw_omni_push

The end-to-end test starts a fake ActivityWatch server and a fake Omnismith
server on localhost, so it needs no network and no real accounts.
"""

import json
import os
import tempfile
import threading
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import aw_omni_push as p

UTC = timezone.utc


def dt(text):
    return p.parse_ts(text)


class TimeHelpers(unittest.TestCase):
    def test_parse_ts_variants(self):
        self.assertEqual(dt("2026-12-03T10:00:00Z"), datetime(2026, 12, 3, 10, tzinfo=UTC))
        self.assertEqual(dt("2026-12-03T12:00:00.5+02:00"),
                         datetime(2026, 12, 3, 10, 0, 0, 500000, tzinfo=UTC))
        self.assertEqual(dt("2026-12-03T10:00:00.123456789+00:00").microsecond, 123456)

    def test_split_by_minute_crosses_minutes_and_hours(self):
        parts = p.split_by_minute(dt("2026-12-03T10:59:30Z"), 90)
        self.assertEqual(parts, [(dt("2026-12-03T10:59:00Z"), 30.0),
                                 (dt("2026-12-03T11:00:00Z"), 60.0)])

    def test_clip(self):
        lo, hi = dt("2026-12-03T10:00:00Z"), dt("2026-12-03T11:00:00Z")
        self.assertEqual(p.clip(dt("2026-12-03T09:59:00Z"), 120, lo, hi), (lo, 60.0))
        self.assertEqual(p.clip(dt("2026-12-03T10:59:30Z"), 60, lo, hi),
                         (dt("2026-12-03T10:59:30Z"), 30.0))
        self.assertIsNone(p.clip(dt("2026-12-03T11:00:00Z"), 60, lo, hi))

    def test_compute_window(self):
        cfg = dict(p.DEFAULTS, safety_margin_minutes=5, first_run_backfill_hours=24,
                   max_window_hours=24)
        now = dt("2026-12-03T12:07:42Z")
        self.assertEqual(p.compute_window(now, None, cfg),
                         (dt("2026-12-02T12:02:00Z"), dt("2026-12-03T12:02:00Z")))
        self.assertEqual(p.compute_window(now, dt("2026-12-03T11:00:00Z"), cfg),
                         (dt("2026-12-03T11:00:00Z"), dt("2026-12-03T12:02:00Z")))
        self.assertIsNone(p.compute_window(now, dt("2026-12-03T12:02:00Z"), cfg))
        # A long backlog is cut into chunks.
        self.assertEqual(p.compute_window(now, dt("2026-11-01T00:00:00Z"), cfg)[1],
                         dt("2026-11-02T00:00:00Z"))


class Aggregation(unittest.TestCase):
    def test_aggregate_and_credit(self):
        lo, hi = dt("2026-12-03T10:00:00Z"), dt("2026-12-03T10:05:00Z")
        result = {
            "active": [
                {"timestamp": "2026-12-03T09:59:30Z", "duration": 90, "data": {"app": "Revit.exe"}},
                {"timestamp": "2026-12-03T10:01:00Z", "duration": 30, "data": {"app": "Game.exe"}},
                {"timestamp": "2026-12-03T10:04:50Z", "duration": 60, "data": {"app": "New.exe"}},
            ],
            "afk": [{"timestamp": "2026-12-03T10:02:00Z", "duration": 120, "data": {"status": "afk"}}],
        }
        t = p.aggregate(result, lo, hi)
        self.assertEqual(dict(t.active), {dt("2026-12-03T10:00:00Z"): 60.0,
                                          dt("2026-12-03T10:01:00Z"): 30.0,
                                          dt("2026-12-03T10:04:00Z"): 10.0})
        self.assertEqual(sum(t.afk.values()), 120.0)
        self.assertEqual(t.app_names["revit.exe"], "Revit.exe")

        apps = {
            "revit.exe": {"attribute_values": {"category": "Работа", "counted": "true"}},
            "game.exe": {"attribute_values": {"category": "Прочее", "counted": "false"}},
        }
        credited = t.credited(p.credit_policy(apps, None))
        self.assertEqual(sum(credited.values()), 60.0)  # new.exe is unknown, not counted
        rule = {"attribute_values": {"count_unknown_apps": "true"}}
        credited = t.credited(p.credit_policy(apps, rule))
        self.assertEqual(sum(credited.values()), 70.0)

    def test_readings_skip_zero_and_cap(self):
        values = p.readings("active_seconds", {dt("2026-12-03T10:01:00Z"): 0.0,
                                               dt("2026-12-03T10:00:00Z"): 60.0000001})
        self.assertEqual(values, [{"attribute_slug": "active_seconds", "value": "60.0",
                                   "updated_at": "2026-12-03T10:00:00Z"}])

    def test_current_rule(self):
        def rule(status, eff):
            return {"id": eff, "attribute_values": {"rule_status": status, "effective_from": eff}}
        rules = [rule("Опубликовано", "2026-11-01"), rule("Опубликовано", "2026-11-30"),
                 rule("Черновик", "2026-12-01"), rule("Опубликовано", "2026-12-10")]
        self.assertEqual(p.current_rule(rules, dt("2026-12-03T00:00:00Z").date())["id"], "2026-11-30")
        self.assertIsNone(p.current_rule(rules, dt("2026-10-01T00:00:00Z").date()))

    def test_pick_bucket_skips_synced(self):
        buckets = {
            "aw-watcher-window_pc1-synced-from-pc1": {"id": "aw-watcher-window_pc1-synced-from-pc1",
                                                      "type": "currentwindow", "hostname": "pc1"},
            "aw-watcher-window_pc1": {"id": "aw-watcher-window_pc1", "type": "currentwindow",
                                      "hostname": "pc1"},
            "aw-watcher-window_pc2": {"id": "aw-watcher-window_pc2", "type": "currentwindow",
                                      "hostname": "pc2"},
        }
        self.assertEqual(p.pick_bucket(buckets, "currentwindow", "pc1", "aw-watcher-window"),
                         "aw-watcher-window_pc1")


# --------------------------------------------------------------------------
# Fake servers for the end-to-end test
# --------------------------------------------------------------------------

AW_EVENTS = {
    "active": [
        {"timestamp": "2026-12-03T10:00:10Z", "duration": 50, "data": {"app": "Revit.exe"}},
        {"timestamp": "2026-12-03T10:01:00Z", "duration": 120, "data": {"app": "WINWORD.EXE"}},
    ],
    "afk": [{"timestamp": "2026-12-03T10:03:00Z", "duration": 60, "data": {"status": "afk"}}],
}


class FakeAW(BaseHTTPRequestHandler):
    queries = []

    def log_message(self, *a):
        pass

    def _send(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/api/0/info":
            self._send({"hostname": "PC-AR-01", "version": "v0.14.2", "device_id": "dev-1"})
        elif self.path == "/api/0/buckets/":
            self._send({
                "aw-watcher-window_PC-AR-01": {"id": "aw-watcher-window_PC-AR-01",
                                               "type": "currentwindow", "hostname": "PC-AR-01"},
                "aw-watcher-afk_PC-AR-01": {"id": "aw-watcher-afk_PC-AR-01",
                                            "type": "afkstatus", "hostname": "PC-AR-01"},
            })
        else:
            self.send_error(404)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        FakeAW.queries.append(body)
        self._send([AW_EVENTS])


class FakeOmni(BaseHTTPRequestHandler):
    entities = {}   # id -> {"template", "external_key", "attributes"}
    metrics = []    # (entity id, reading)
    headers_seen = []

    def log_message(self, *a):
        pass

    def _send(self, obj, status=200):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _find(self, template, key):
        for eid, e in self.entities.items():
            if e["template"] == template and e["external_key"] == key:
                return eid
        return None

    def do_GET(self):
        FakeOmni.headers_seen.append(dict(self.headers))
        url = urlparse(self.path)
        if url.path == "/v1/discovery/project-schema":
            self._send({"attributes": [{"slug": "os", "options": [
                {"id": "os-win", "value": "Windows"}, {"id": "os-linux", "value": "Linux"},
                {"id": "os-mac", "value": "macOS"}]},
                {"slug": "category", "options": [
                    {"id": "cat-work", "value": "Работа"},
                    {"id": "cat-unknown", "value": "Не определено"}]}]})
        elif url.path.endswith("/by-key"):
            template = url.path.split("/")[4]
            eid = self._find(template, parse_qs(url.query)["key"][0])
            if eid:
                self._send({"id": eid})
            else:
                self._send({"error": "not found"}, 404)
        else:
            self._send({"error": "no route"}, 404)

    def do_POST(self):
        url = urlparse(self.path)
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if url.path == "/v1/entities/batch":
            results = []
            for i, op in enumerate(body["operations"]):
                assert op["op"] == "upsert", op
                eid = self._find(op["template"], op["external_key"])
                created = eid is None
                if created:
                    eid = str(uuid.uuid4())
                    self.entities[eid] = {"template": op["template"],
                                          "external_key": op["external_key"], "attributes": {}}
                self.entities[eid]["attributes"].update(op["attributes"])
                results.append({"index": i, "op": "upsert", "id": eid, "status": "ok",
                                "created": created})
            self._send({"total": len(results), "failed": 0, "results": results})
        elif url.path.startswith("/v1/entities/search/"):
            template = url.path.rsplit("/", 1)[1]
            data = [{"id": eid, "external_key": e["external_key"],
                     "attribute_values": e["attributes"]}
                    for eid, e in self.entities.items() if e["template"] == template]
            self._send({"data": data, "total": len(data), "limit": 100, "offset": 0})
        elif url.path.endswith("/metrics"):
            eid = url.path.split("/")[3]
            for reading in body["metric_values"]:
                FakeOmni.metrics.append((eid, reading))
            self._send(None, 202)
        else:
            self._send({"error": "no route"}, 404)


def serve(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class EndToEnd(unittest.TestCase):
    def setUp(self):
        FakeOmni.entities, FakeOmni.metrics, FakeAW.queries = {}, [], []
        self.aw, self.omni = serve(FakeAW), serve(FakeOmni)
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = dict(p.DEFAULTS,
                        aw_url=f"http://127.0.0.1:{self.aw.server_port}",
                        omni_url=f"http://127.0.0.1:{self.omni.server_port}/v1",
                        omni_token="test-token", project_id="proj-1",
                        employee_key="amorozov", employee_name="Алексей Морозов",
                        state_file=os.path.join(self.tmp.name, "state.json"),
                        first_run_backfill_hours=1)

    def tearDown(self):
        for server in (self.aw, self.omni):
            server.shutdown()
            server.server_close()
        self.tmp.cleanup()

    def by_template(self, template):
        return {e["external_key"]: (eid, e) for eid, e in FakeOmni.entities.items()
                if e["template"] == template}

    def test_full_run_then_nothing_new(self):
        now = dt("2026-12-03T10:10:30Z")
        self.assertEqual(p.run(self.cfg, now=now), 0)

        # The AW query window ends on a whole minute, margin applied.
        self.assertEqual(FakeAW.queries[0]["timeperiods"],
                         ["2026-12-03T09:05:00Z/2026-12-03T10:05:00Z"])
        self.assertIn("active = filter_period_intersect(window, not_afk);",
                      FakeAW.queries[0]["query"])

        emp = self.by_template("employee")
        self.assertEqual(emp["amorozov"][1]["attributes"]["full_name"], "Алексей Морозов")
        dev_id, dev = self.by_template("device")["dev-1"]
        self.assertEqual(dev["attributes"]["hostname"], "PC-AR-01")
        self.assertEqual(dev["attributes"]["employee"], emp["amorozov"][0])
        self.assertEqual(set(self.by_template("app")), {"revit.exe", "winword.exe"})
        # A new app gets the "unknown" category in the create request itself.
        self.assertEqual(self.by_template("app")["winword.exe"][1]["attributes"]["category"],
                         "cat-unknown")
        self.assertEqual(set(self.by_template("app_usage")), {"dev-1:revit.exe", "dev-1:winword.exe"})

        device_readings = [r for eid, r in FakeOmni.metrics if eid == dev_id]
        active = {r["updated_at"]: float(r["value"]) for r in device_readings
                  if r["attribute_slug"] == "active_seconds"}
        self.assertEqual(active, {"2026-12-03T10:00:00Z": 50.0, "2026-12-03T10:01:00Z": 60.0,
                                  "2026-12-03T10:02:00Z": 60.0})
        afk = [r for r in device_readings if r["attribute_slug"] == "afk_seconds"]
        self.assertEqual([(r["updated_at"], r["value"]) for r in afk],
                         [("2026-12-03T10:03:00Z", "60.0")])
        # New apps have the "unknown" category and no rule is published: nothing credited.
        self.assertFalse([r for r in device_readings if r["attribute_slug"] == "credited_seconds"])

        # Headers carry the token and the project.
        self.assertEqual(FakeOmni.headers_seen[0]["Authorization"], "Bearer test-token")
        self.assertEqual(FakeOmni.headers_seen[0]["X-Omnismith-Project-Id"], "proj-1")

        # State moved on; a second run at the same time sends nothing new.
        state = p.load_json(self.cfg["state_file"], {})
        self.assertEqual(state["pushed_until"], "2026-12-03T10:05:00Z")
        count = len(FakeOmni.metrics)
        self.assertEqual(p.run(self.cfg, now=now), 0)
        self.assertEqual(len(FakeOmni.metrics), count)

    def test_dry_run_sends_and_saves_nothing(self):
        self.assertEqual(p.run(dict(self.cfg, omni_token=None), dry_run=True,
                               now=dt("2026-12-03T10:10:30Z")), 0)
        self.assertEqual(FakeOmni.entities, {})
        self.assertFalse(os.path.exists(self.cfg["state_file"]))


if __name__ == "__main__":
    unittest.main()
