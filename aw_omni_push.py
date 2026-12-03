#!/usr/bin/env python3
"""Push ActivityWatch data from this machine to Omnismith.

Run it every 10-15 minutes (cron, systemd timer or Windows Task Scheduler).
Each run:

1. reads the local ActivityWatch server (default http://localhost:5600);
2. takes the events from the last pushed minute up to "now - safety margin",
   rounded down to a whole minute;
3. sums active (not-AFK) time, AFK time and per-app time for each minute;
4. upserts the Device, App and App Usage records in Omnismith;
5. sends one metric reading per minute and metric;
6. saves the new "pushed until" minute in the state file.

Windows always end on a whole minute, so two runs never send a reading for
the same minute. Omnismith keeps the first reading for a record, metric and
timestamp, so a repeated run (for example after a crash before the state was
saved) changes nothing.

Only the Python standard library is used (Python 3.9+).
"""

import argparse
import json
import os
import platform
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

VERSION = "0.1.1"

DEFAULT_CONFIG_DIR = os.path.join(os.path.expanduser("~"), ".aw-omni-push")

DEFAULTS = {
    "aw_url": "http://localhost:5600",
    "omni_url": "https://api.omnismith.io/v1",
    "omni_token": None,          # better: environment variable OMNI_TOKEN
    "project_id": None,          # Omnismith project UUID
    "employee_key": None,        # external key of the Сотрудник record
    "employee_name": None,       # ФИО, used to create the employee if missing
    "state_file": os.path.join(DEFAULT_CONFIG_DIR, "state.json"),
    "safety_margin_minutes": 5,  # must be longer than the AFK timeout (3 min)
    "first_run_backfill_hours": 24,
    "max_window_hours": 24,      # one chunk; a backlog is sent in several chunks
}

ENV_OVERRIDES = {
    "OMNI_TOKEN": "omni_token",
    "OMNI_PROJECT_ID": "project_id",
    "OMNI_URL": "omni_url",
    "AW_URL": "aw_url",
}

# Template and attribute slugs created in the "ActivityWatch Console" project.
T_EMPLOYEE, T_DEVICE, T_APP, T_USAGE, T_RULE = (
    "employee", "device", "app", "app_usage", "time_rule")

UNKNOWN_CATEGORY = "Не определено"
PUBLISHED_RULE = "Опубликовано"
OS_LABELS = {"Windows": "Windows", "Darwin": "macOS", "Linux": "Linux"}
TRUE_WORDS = {"true", "1", "yes", "да"}

METRIC_CHUNK = 500   # readings per ingest call
BATCH_CHUNK = 100    # documented maximum for /entities/batch


def log(msg):
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{stamp}] {msg}", flush=True)


# --------------------------------------------------------------------------
# Time helpers
# --------------------------------------------------------------------------

_FRACTION = re.compile(r"\.(\d+)")


def parse_ts(value):
    """Parse an RFC 3339 timestamp from ActivityWatch into an aware UTC datetime."""
    text = value.strip().replace("Z", "+00:00")
    # Python < 3.11 accepts only 3 or 6 fraction digits.
    text = _FRACTION.sub(lambda m: "." + (m.group(1) + "000000")[:6], text, count=1)
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def fmt_ts(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def floor_minute(dt):
    return dt.replace(second=0, microsecond=0)


def clip(start, seconds, lo, hi):
    """Clip the interval [start, start + seconds) to [lo, hi). None if empty."""
    s = max(start, lo)
    e = min(start + timedelta(seconds=seconds), hi)
    if e <= s:
        return None
    return s, (e - s).total_seconds()


def split_by_minute(start, seconds):
    """Split an interval into (minute_start, seconds_in_that_minute) parts."""
    parts = []
    t = start
    end = start + timedelta(seconds=seconds)
    while t < end:
        minute = floor_minute(t)
        nxt = min(minute + timedelta(minutes=1), end)
        parts.append((minute, (nxt - t).total_seconds()))
        t = nxt
    return parts


def compute_window(now, pushed_until, cfg):
    """Return (start, end) of the next window, or None if nothing is due."""
    end = floor_minute(now - timedelta(minutes=cfg["safety_margin_minutes"]))
    if pushed_until is None:
        start = end - timedelta(hours=cfg["first_run_backfill_hours"])
    else:
        start = pushed_until
    if start >= end:
        return None
    end = min(end, start + timedelta(hours=cfg["max_window_hours"]))
    return start, end


# --------------------------------------------------------------------------
# Aggregation
# --------------------------------------------------------------------------

def app_key(name):
    key = (name or "").strip().lower()
    return key or "unknown"


class MinuteTotals:
    """Seconds per minute for the device and for each app."""

    def __init__(self):
        self.active = defaultdict(float)
        self.afk = defaultdict(float)
        self.apps = defaultdict(lambda: defaultdict(float))
        self.app_names = {}

    def add_active(self, ev_start, seconds, app_name):
        key = app_key(app_name)
        self.app_names.setdefault(key, (app_name or "").strip() or key)
        for minute, sec in split_by_minute(ev_start, seconds):
            self.active[minute] += sec
            self.apps[key][minute] += sec

    def add_afk(self, ev_start, seconds):
        for minute, sec in split_by_minute(ev_start, seconds):
            self.afk[minute] += sec

    def credited(self, is_credited):
        """Seconds per minute in the apps for which is_credited(key) is true."""
        out = defaultdict(float)
        for key, minutes in self.apps.items():
            if is_credited(key):
                for minute, sec in minutes.items():
                    out[minute] += sec
        return out


def aggregate(result, lo, hi):
    """Turn the AW query result into MinuteTotals, clipped to [lo, hi)."""
    totals = MinuteTotals()
    for ev in result.get("active") or []:
        part = clip(parse_ts(ev["timestamp"]), float(ev.get("duration") or 0), lo, hi)
        if part:
            totals.add_active(part[0], part[1], (ev.get("data") or {}).get("app"))
    for ev in result.get("afk") or []:
        part = clip(parse_ts(ev["timestamp"]), float(ev.get("duration") or 0), lo, hi)
        if part:
            totals.add_afk(*part)
    return totals


def readings(slug, per_minute):
    """Metric readings for one metric, one per minute, zeros skipped."""
    out = []
    for minute in sorted(per_minute):
        value = min(60.0, round(per_minute[minute], 3))
        if value > 0:
            out.append({"attribute_slug": slug, "value": repr(value),
                        "updated_at": fmt_ts(minute)})
    return out


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

class HttpError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def http_json(method, url, body=None, headers=None, timeout=60, retries=3):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = {"Accept": "application/json", "User-Agent": f"aw-omni-push/{VERSION}"}
    if data is not None:
        hdrs["Content-Type"] = "application/json"
    hdrs.update(headers or {})
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return json.loads(raw) if raw.strip() else None
        except urllib.error.HTTPError as e:
            text = e.read()[:800].decode("utf-8", "replace")
            e.close()
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(2 ** attempt)
                continue
            raise HttpError(e.code, f"{method} {url} -> HTTP {e.code}: {text}") from None
        except urllib.error.URLError as e:
            if attempt < retries:
                time.sleep(2 ** attempt)
                continue
            raise HttpError(None, f"{method} {url} -> {e.reason}") from None
    raise AssertionError("unreachable")


# --------------------------------------------------------------------------
# ActivityWatch
# --------------------------------------------------------------------------

class ActivityWatch:
    def __init__(self, base_url):
        self.base = base_url.rstrip("/") + "/api/0"

    def info(self):
        return http_json("GET", self.base + "/info")

    def buckets(self):
        return http_json("GET", self.base + "/buckets/")

    def query(self, start, end, statements):
        body = {"timeperiods": [f"{fmt_ts(start)}/{fmt_ts(end)}"], "query": statements}
        return http_json("POST", self.base + "/query/", body, timeout=300)[0]


def pick_bucket(buckets, bucket_type, hostname, prefix):
    """Pick this host's own bucket of a type; skip buckets imported by aw-sync."""
    found = [b for bid, b in buckets.items()
             if b.get("type") == bucket_type
             and "-synced-from-" not in bid
             and (b.get("hostname") == hostname or bid.endswith("_" + hostname))]
    found.sort(key=lambda b: (not b["id"].startswith(prefix), b["id"]))
    return found[0]["id"] if found else None


def build_query(window_bucket, afk_bucket):
    w = json.dumps(window_bucket)
    if not afk_bucket:
        return [f"window = query_bucket({w});",
                'RETURN = {"active": window, "afk": []};']
    a = json.dumps(afk_bucket)
    return [
        f"window = query_bucket({w});",
        f"afk = query_bucket({a});",
        'not_afk = filter_keyvals(afk, "status", ["not-afk"]);',
        'is_afk = filter_keyvals(afk, "status", ["afk"]);',
        "active = filter_period_intersect(window, not_afk);",
        'RETURN = {"active": active, "afk": is_afk};',
    ]


# --------------------------------------------------------------------------
# Omnismith
# --------------------------------------------------------------------------

class Omnismith:
    def __init__(self, base_url, token, project_id):
        self.base = base_url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}",
                        "X-Omnismith-Project-Id": project_id}

    def _call(self, method, path, body=None, query=None):
        url = self.base + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        return http_json(method, url, body, self.headers)

    def list_item_ids(self):
        """{attribute slug: {label: list item id}} from the project schema."""
        schema = self._call("GET", "/discovery/project-schema") or {}
        if "attributes" not in schema and isinstance(schema.get("data"), dict):
            schema = schema["data"]
        out = {}
        for attr in schema.get("attributes") or []:
            options = attr.get("options") or attr.get("items") or []
            if options:
                out[attr.get("slug")] = {o.get("value"): o.get("id") for o in options}
        return out

    def get_by_key(self, template, key):
        try:
            return self._call("GET", f"/entities/template/{template}/by-key", query={"key": key})
        except HttpError as e:
            if e.status == 404:
                return None
            raise

    def search_all(self, template, fields=None):
        records, offset = [], 0
        while True:
            body = {"filter_groups": []}
            if fields:
                body["fields"] = fields
            page = self._call("POST", f"/entities/search/{template}", body,
                              {"limit": 100, "offset": offset}) or {}
            data = page.get("data") or []
            records.extend(data)
            offset += len(data)
            if not data or offset >= int(page.get("total") or 0):
                return records

    def batch(self, operations):
        """Run batch writes in chunks; return the results; fail on any error."""
        results = []
        for i in range(0, len(operations), BATCH_CHUNK):
            resp = self._call("POST", "/entities/batch",
                              {"operations": operations[i:i + BATCH_CHUNK]}) or {}
            failed = [r for r in resp.get("results") or [] if r.get("status") != "ok"]
            if failed:
                raise HttpError(422, "batch write failed: " + json.dumps(failed, ensure_ascii=False)[:1500])
            results.extend(resp.get("results") or [])
        return results

    def upsert_many(self, template, items):
        """items: {external_key: attributes}. Returns {external_key: entity id}."""
        keys = list(items)
        ops = [{"op": "upsert", "template": template, "external_key": k,
                "attributes": items[k]} for k in keys]
        results = self.batch(ops)
        return {k: r["id"] for k, r in zip(keys, results)}

    def ingest(self, entity_id, metric_values):
        for i in range(0, len(metric_values), METRIC_CHUNK):
            self._call("POST", f"/entities/{entity_id}/metrics",
                       {"metric_values": metric_values[i:i + METRIC_CHUNK]})


def values_of(record):
    return record.get("attribute_values") or {}


def is_true(value):
    return str(value).strip().lower() in TRUE_WORDS


def current_rule(rules, day):
    """The published rule with the latest effective_from that is not after `day`."""
    best, best_from = None, None
    for rec in rules:
        v = values_of(rec)
        if v.get("rule_status") != PUBLISHED_RULE:
            continue
        try:
            eff = date.fromisoformat(str(v.get("effective_from"))[:10])
        except ValueError:
            continue
        if eff <= day and (best_from is None or eff > best_from):
            best, best_from = rec, eff
    return best


def credit_policy(apps_by_key, rule):
    """Return is_credited(app_key) for the apps catalogue and the current rule."""
    count_unknown = bool(rule) and is_true(values_of(rule).get("count_unknown_apps"))

    def is_credited(key):
        rec = apps_by_key.get(key)
        if rec is None:  # just created: default category and counted = true
            return count_unknown
        v = values_of(rec)
        if not is_true(v.get("counted", "true")):
            return False
        if v.get("category") in (None, "", UNKNOWN_CATEGORY):
            return count_unknown
        return True
    return is_credited


# --------------------------------------------------------------------------
# State and config
# --------------------------------------------------------------------------

def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def save_json(path, data):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def load_config(path):
    cfg = dict(DEFAULTS)
    if path:
        cfg.update(load_json(path, {}))
    for env, key in ENV_OVERRIDES.items():
        if os.environ.get(env):
            cfg[key] = os.environ[env]
    return cfg


# --------------------------------------------------------------------------
# One window
# --------------------------------------------------------------------------

def push_window(cfg, aw, omni, info, buckets_ids, start, end, state, dry_run, lists=None):
    window_bucket, afk_bucket = buckets_ids
    result = aw.query(start, end, build_query(window_bucket, afk_bucket))
    totals = aggregate(result, start, end)
    active_total = sum(totals.active.values())
    log(f"window {fmt_ts(start)} .. {fmt_ts(end)}: active {active_total / 60:.1f} min, "
        f"AFK {sum(totals.afk.values()) / 60:.1f} min, {len(totals.apps)} apps")

    if dry_run:
        for key, minutes in sorted(totals.apps.items(), key=lambda kv: -sum(kv[1].values())):
            log(f"  {key}: {sum(minutes.values()) / 60:.1f} min")
        sample = readings("active_seconds", totals.active)[:5]
        log("  sample readings: " + json.dumps(sample))
        return

    device_id = info["device_id"]
    hostname = info["hostname"]
    ids = state.setdefault("entity_ids", {})

    # Apps: read the catalogue every run, because people change category/counted.
    apps_by_key = {r.get("external_key"): r for r in omni.search_all(
        T_APP, ["title", "category", "counted"]) if r.get("external_key")}
    # Send the "unknown" category with the create. Do not rely on the template
    # default: automations on "record created" see only the values in the request.
    unknown_id = (lists or {}).get("category", {}).get(UNKNOWN_CATEGORY)
    extra = {"category": unknown_id} if unknown_id else {}
    new_apps = {k: {"title": totals.app_names[k], **extra}
                for k in totals.apps if k not in apps_by_key}
    app_ids = {k: r["id"] for k, r in apps_by_key.items()}
    if new_apps:
        app_ids.update(omni.upsert_many(T_APP, new_apps))
        log(f"created {len(new_apps)} new app(s): {', '.join(sorted(new_apps))}")

    rule = current_rule(omni.search_all(T_RULE), end.date())
    if rule is None:
        log("no published time rule: unknown apps are not credited")
    is_credited = credit_policy(apps_by_key, rule)

    # App usage records: one per device and app.
    usage_ids = ids.setdefault("usage", {})
    missing = {f"{device_id}:{k}": {"device": ids["device"], "app": app_ids[k],
                                    "usage_label": f"{hostname} / {totals.app_names[k]}"}
               for k in totals.apps if f"{device_id}:{k}" not in usage_ids}
    if missing:
        usage_ids.update(omni.upsert_many(T_USAGE, missing))

    # Metrics.
    device_values = (readings("active_seconds", totals.active)
                     + readings("afk_seconds", totals.afk)
                     + readings("credited_seconds", totals.credited(is_credited)))
    sent = len(device_values)
    if device_values:
        omni.ingest(ids["device"], device_values)
    for key, minutes in totals.apps.items():
        values = readings("active_seconds", minutes)
        if not values:
            continue
        usage_key = f"{device_id}:{key}"
        try:
            omni.ingest(usage_ids[usage_key], values)
        except HttpError as e:
            if e.status != 404:
                raise
            # The cached record was deleted in Omnismith: create it again.
            usage_ids.update(omni.upsert_many(T_USAGE, {usage_key: {
                "device": ids["device"], "app": app_ids[key],
                "usage_label": f"{hostname} / {totals.app_names[key]}"}}))
            omni.ingest(usage_ids[usage_key], values)
        sent += len(values)
    log(f"sent {sent} metric readings")


def ensure_device(cfg, omni, info, lists, state):
    """Upsert the Device record (and the employee link); remember its id."""
    attrs = {"hostname": info["hostname"],
             "aw_version": str(info.get("version") or ""),
             "last_seen": fmt_ts(datetime.now(timezone.utc))}
    os_label = OS_LABELS.get(platform.system())
    os_id = lists.get("os", {}).get(os_label)
    if os_id:
        attrs["os"] = os_id

    if cfg.get("employee_key"):
        emp = omni.get_by_key(T_EMPLOYEE, cfg["employee_key"])
        if emp is None and cfg.get("employee_name"):
            emp_id = omni.upsert_many(T_EMPLOYEE, {cfg["employee_key"]: {
                "full_name": cfg["employee_name"]}})[cfg["employee_key"]]
            log(f"created employee {cfg['employee_name']!r}")
        elif emp is None:
            emp_id = None
            log(f"employee key {cfg['employee_key']!r} not found; set employee_name to create it")
        else:
            emp_id = emp["id"]
        if emp_id:
            attrs["employee"] = emp_id

    device_id = omni.upsert_many(T_DEVICE, {info["device_id"]: attrs})[info["device_id"]]
    state.setdefault("entity_ids", {})["device"] = device_id


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def run(cfg, dry_run=False, now=None):
    aw = ActivityWatch(cfg["aw_url"])
    try:
        info = aw.info()
        buckets = aw.buckets()
    except HttpError as e:
        log(f"cannot reach ActivityWatch at {cfg['aw_url']}: {e}")
        return 2

    hostname = info["hostname"]
    if not info.get("device_id"):
        log("ActivityWatch did not return a device_id (old server?); using hostname")
        info["device_id"] = hostname
    window_bucket = pick_bucket(buckets, "currentwindow", hostname, "aw-watcher-window")
    afk_bucket = pick_bucket(buckets, "afkstatus", hostname, "aw-watcher-afk")
    if not window_bucket:
        log(f"no window bucket for host {hostname!r}; is aw-watcher-window running?")
        return 3
    if not afk_bucket:
        log("no AFK bucket: all window time counts as active")
    log(f"host {hostname}, device {info['device_id']}, buckets {window_bucket}, {afk_bucket}")

    omni = None
    if not dry_run:
        if not cfg.get("omni_token") or not cfg.get("project_id"):
            log("set OMNI_TOKEN and project_id (or OMNI_PROJECT_ID) first")
            return 4
        omni = Omnismith(cfg["omni_url"], cfg["omni_token"], cfg["project_id"])

    state_path = cfg["state_file"]
    state = load_json(state_path, {})
    if state.get("device_id") not in (None, info["device_id"]):
        log("state file belongs to another device; starting fresh")
        state = {}
    state["device_id"] = info["device_id"]

    try:
        lists = omni.list_item_ids() if omni else {}
        if omni:
            ensure_device(cfg, omni, info, lists, state)
            save_json(state_path, state)
        now = now or datetime.now(timezone.utc)
        while True:
            pushed = state.get("pushed_until")
            window = compute_window(now, parse_ts(pushed) if pushed else None, cfg)
            if window is None:
                log("nothing new to push")
                return 0
            start, end = window
            push_window(cfg, aw, omni, info, (window_bucket, afk_bucket),
                        start, end, state, dry_run, lists)
            if dry_run:
                return 0
            state["pushed_until"] = fmt_ts(end)
            save_json(state_path, state)
    except HttpError as e:
        log(f"error: {e}")
        return 1


def main(argv=None):
    # A Windows console or pipe may use a code page without Cyrillic:
    # never let an app or employee name stop the run.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")
    p = argparse.ArgumentParser(description="Push ActivityWatch data to Omnismith.")
    p.add_argument("--config", default=os.path.join(DEFAULT_CONFIG_DIR, "config.json"),
                   help="JSON config file (default: %(default)s)")
    p.add_argument("--dry-run", action="store_true",
                   help="read ActivityWatch and print totals; send nothing, save nothing")
    p.add_argument("--version", action="version", version=VERSION)
    args = p.parse_args(argv)
    return run(load_config(args.config), dry_run=args.dry_run)


if __name__ == "__main__":
    sys.exit(main())
