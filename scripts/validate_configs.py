#!/usr/bin/env python3
"""Validate the example YAML configs against their JSON Schemas, plus cross-record rules.

    .venv/bin/python -I scripts/validate_configs.py              # validate configs/*.example.yaml
    .venv/bin/python -I scripts/validate_configs.py --self-test  # prove that broken configs fail

Helper tooling only; not part of the data path.
"""

from __future__ import annotations

import argparse
import copy
from datetime import datetime
import ipaddress
import json
import sys
from collections import defaultdict
from pathlib import Path

import fastjsonschema
import yaml

ROOT = Path(__file__).resolve().parent.parent
PAIRS = [
    ("configs/devices.example.yaml", "configs/schema/devices.schema.json", "devices"),
    ("configs/platform.example.yaml", "configs/schema/platform.schema.json", "platform"),
    ("configs/alert-rules.example.yaml", "configs/schema/alert-rules.schema.json", "rules"),
]
DEVICE_CHECKS = {"device_silent", "device_all_quarantined"}


def load_yaml(path: Path):
    # safe_load only: no arbitrary object construction.
    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh)


# Broader prefixes would effectively switch the admission checks off.
MIN_PREFIX = {"nat_pools": {4: 16, 6: 32}, "subscriber_ranges": {4: 8, 6: 16}}


def parse_cidrs(did: str, field: str, values: list[str], errors: list[str]) -> list:
    nets = []
    for value in values:
        try:
            net = ipaddress.ip_network(value, strict=True)
        except ValueError:
            errors.append(f"{did}: admission.{field}: {value!r} is not a valid network (host bits set?)")
            continue
        if str(net) != value:
            errors.append(f"{did}: admission.{field}: {value!r} is not in canonical form ({net})")
        if net.prefixlen < MIN_PREFIX[field][net.version]:
            errors.append(f"{did}: admission.{field}: {value} is too broad")
        nets.append(net)
    for i, a in enumerate(nets):
        for b in nets[i + 1 :]:
            if a.version == b.version and a.overlaps(b):
                errors.append(f"{did}: admission.{field}: {a} overlaps {b}")
    return nets


def check_nat_pool_overlaps(doc: dict, pools: dict[str, list], errors: list[str]) -> None:
    groups = {d["device_id"]: d["admission"]["shared_nat_pool_group"] for d in doc["devices"]}
    ids = list(pools)
    for i, a in enumerate(ids):
        for b in ids[i + 1 :]:
            if groups[a] is not None and groups[a] == groups[b]:
                continue
            for net_a in pools[a]:
                for net_b in pools[b]:
                    if net_a.version == net_b.version and net_a.overlaps(net_b):
                        errors.append(f"{a} and {b}: NAT pools {net_a} and {net_b} overlap")


def cross_check_devices(doc: dict) -> list[str]:
    errors = []
    pools: dict[str, list] = {}
    tenant_ids = [t["tenant_id"] for t in doc["tenants"]]
    for dup in {t for t in tenant_ids if tenant_ids.count(t) > 1}:
        errors.append(f"duplicate tenant_id {dup!r}")
    device_ids = [d["device_id"] for d in doc["devices"]]
    for dup in {d for d in device_ids if device_ids.count(d) > 1}:
        errors.append(f"duplicate device_id {dup!r}")

    by_source: dict[str, set[str]] = defaultdict(set)
    claims: dict[tuple[str, str], str] = {}
    for d in doc["devices"]:
        did = d["device_id"]
        pools[did] = parse_cidrs(did, "nat_pools", d["admission"]["nat_pools"], errors)
        parse_cidrs(did, "subscriber_ranges", d["admission"]["subscriber_ranges"], errors)
        if d["tenant_id"] not in tenant_ids:
            errors.append(f"{did}: unknown tenant_id {d['tenant_id']!r}")
        for addr in d["identity"]["source_addresses"]:
            try:
                ip = ipaddress.ip_address(addr)
            except ValueError:
                errors.append(f"{did}: invalid source address {addr!r}")
                continue
            if str(ip) != addr:
                errors.append(f"{did}: source address {addr!r} is not in canonical form ({ip})")
            by_source[addr].add(d["tenant_id"])
            if d["enabled"]:
                key = (addr, d["identity"]["reported_name"])
                if key in claims:
                    errors.append(f"{did}: source {addr} + reported_name {key[1]!r} already used by {claims[key]}")
                claims[key] = did
    for addr, tenants in by_source.items():
        if len(tenants) > 1:
            errors.append(f"source address {addr} is shared by several tenants {sorted(tenants)} (ADR 0010 forbids)")
    # Devices sharing a source report their names in the same header field (ADR 0033).
    fields = defaultdict(set)
    for d in doc["devices"]:
        for addr in d["identity"]["source_addresses"]:
            fields[addr].add(d["identity"].get("reported_name_field", "tag"))
    for addr, used in sorted(fields.items()):
        if len(used) > 1:
            errors.append(f"source address {addr} mixes reported_name_field values {sorted(used)}")
    for d in doc["devices"]:
        if d["identity"]["reported_name"] is None:
            for addr in d["identity"]["source_addresses"]:
                others = [o["device_id"] for o in doc["devices"] if o is not d and addr in o["identity"]["source_addresses"]]
                if others:
                    errors.append(f"{d['device_id']}: shares source {addr} with {others}, so it needs a reported_name")
        if d["config_version"] > doc["config_version"]:
            errors.append(f"{d['device_id']}: config_version is newer than the file's")
        muted = d.get("monitoring", {}).get("muted_until")
        if muted is not None:
            try:
                datetime.fromisoformat(muted)
            except ValueError:
                errors.append(f"{d['device_id']}: monitoring.muted_until {muted!r} is not a valid time")
    check_nat_pool_overlaps(doc, pools, errors)
    return errors


def is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def cross_check_platform(doc: dict) -> list[str]:
    errors = []
    k = doc["kafka"]
    brokers_loopback = all(is_loopback(b.rsplit(":", 1)[0]) for b in k["bootstrap_servers"])
    catalog = doc["catalog"]
    if k["min_insync_replicas"] > k["replication_factor"]:
        errors.append("kafka.min_insync_replicas must be <= replication_factor")
    if k["retention_hours"] != doc["retention"]["kafka_hours"]:
        errors.append("kafka.retention_hours must equal retention.kafka_hours")
    if k["security"]["protocol"] == "plaintext" and not brokers_loopback:
        errors.append("plaintext Kafka is allowed on loopback only")
    if catalog["sslmode"] not in ("verify-full", "verify-ca") and not is_loopback(catalog["host"]):
        errors.append("catalog must use sslmode verify-full or verify-ca unless it is on loopback")
    if doc["deployment"] == "single_host":  # ADR 0014
        if len(k["bootstrap_servers"]) != 1 or not brokers_loopback:
            errors.append("single_host requires exactly one Kafka broker on loopback")
        if k["replication_factor"] != 1 or k["min_insync_replicas"] != 1:
            errors.append("single_host requires kafka replication_factor = 1 and min_insync_replicas = 1")
        if not is_loopback(catalog["host"]):
            errors.append("single_host requires the catalog on loopback")
    elif doc["environment"] == "production":
        if k["replication_factor"] < 3 or k["min_insync_replicas"] < 2:
            errors.append("multi_node production requires kafka replication_factor >= 3 and min_insync_replicas >= 2")
        if k["security"]["protocol"] == "plaintext":
            errors.append("multi_node production must not use plaintext Kafka")
    s = doc["segments"]
    if s["target_file_size_mib"] > s["max_file_size_mib"]:
        errors.append("segments.target_file_size_mib must be <= max_file_size_mib")
    st = doc["storage"]
    if not (st["inprogress_dir"] + "/").startswith(st["data_root"].rstrip("/") + "/"):
        errors.append("storage.inprogress_dir must be inside data_root (same filesystem for atomic rename)")
    shares = k["retention_shares"]
    if shares["raw"] + shares["normalized"] + shares["quarantine"] != 100:
        errors.append("kafka.retention_shares must add up to 100")
    i = doc["ingest"]
    if i["quarantine_payload_limit_bytes"] > i["max_message_bytes"] * 2:
        errors.append("ingest.quarantine_payload_limit_bytes looks unreasonably large vs max_message_bytes")
    api = doc.get("api")  # part 2.4a1; isp-api checks the same again when it starts
    if api:
        if api["listen"].rsplit(":", 1)[1] == api["metrics_listen"].rsplit(":", 1)[1]:
            errors.append("api.listen and api.metrics_listen must use different ports")
        if api["read_header_timeout_ms"] > api["read_timeout_seconds"] * 1000:
            errors.append("api.read_header_timeout_ms must not exceed api.read_timeout_seconds")
        if api["user"] == catalog["user"]:  # part 2.4a2b: never the writer's login
            errors.append("api.user must be isp-api's own login, not catalog.user")
        if api["session_idle_minutes"] > api["session_absolute_hours"] * 60:  # part 2.4b3b1
            errors.append("api.session_idle_minutes must not exceed api.session_absolute_hours")
        if api["sessions_max"] < api["sessions_per_user"]:
            errors.append("api.sessions_max must be at least api.sessions_per_user")
    return errors


def alert_name(rule: dict) -> str:
    """The alert a rule raises: `alert`, or the id in CamelCase (pipeline_down raises PipelineDown)."""
    return rule.get("alert") or "".join(part[:1].upper() + part[1:] for part in rule["id"].split("_"))


def cross_check_rules(doc: dict) -> list[str]:
    """The same rules isp-monitor applies at load (crates/monitor/src/rules.rs), in short."""
    errors, ids = [], set()
    alerts = {alert_name(r) for r in doc["rules"]}
    for rule in doc["rules"]:
        if rule["id"] in ids:
            errors.append(f"rule id {rule['id']} appears twice")
        ids.add(rule["id"])
        for name in rule.get("inhibits", []):
            if name not in alerts:
                errors.append(f"rule {rule['id']} inhibits {name}, which no rule raises")
        if rule["severity"] == "per_device" and rule["check"] not in DEVICE_CHECKS:
            errors.append(f"rule {rule['id']}: severity per_device is only for device checks")
    return errors


def cross_check_rules_platform(rules: dict, platform: dict) -> list[str]:
    groups = set(platform["monitoring"]["notify_groups"])
    return [f"rule {r['id']} notifies {g}, which is not in monitoring.notify_groups"
            for r in rules["rules"] for g in r["notify"] if g not in groups]


CROSS = {"devices": cross_check_devices, "platform": cross_check_platform, "rules": cross_check_rules}


def cross_check_both(devices: dict, platform: dict) -> list[str]:
    errors = []
    groups = set(platform["monitoring"]["notify_groups"])
    late_window = platform["ingest"]["late_window_seconds"]
    for d in devices["devices"]:
        for group in d.get("monitoring", {}).get("notify", []):
            if group not in groups:
                errors.append(f"{d['device_id']}: monitoring.notify group {group!r} is not in platform.yaml")
        if d["admission"]["clock_skew_tolerance_seconds"] > late_window:
            errors.append(f"{d['device_id']}: clock skew tolerance is longer than the late window")
    return errors


def validate(doc, schema_path: Path, kind: str) -> list[str]:
    validator = fastjsonschema.compile(json.loads(schema_path.read_text()))
    try:
        validator(doc)
    except fastjsonschema.JsonSchemaException as exc:
        return [f"schema: {exc.message}"]
    return CROSS[kind](doc)


def self_test() -> int:
    """Each mutation must be rejected. Proves the schema and cross-checks actually bite."""
    devices = load_yaml(ROOT / PAIRS[0][0])
    platform = load_yaml(ROOT / PAIRS[1][0])
    rules = load_yaml(ROOT / PAIRS[2][0])

    def mut(base, fn):
        doc = copy.deepcopy(base)
        fn(doc)
        return doc

    cases = [
        ("devices", "unknown key", mut(devices, lambda d: d["devices"][0].update(foo=1))),
        ("devices", "port 70000", mut(devices, lambda d: d["devices"][0]["transport"].update(port=70000))),
        ("devices", "duplicate device_id", mut(devices, lambda d: d["devices"].append(copy.deepcopy(d["devices"][0])))),
        ("devices", "silence 0 minutes", mut(devices, lambda d: d["devices"][0]["monitoring"].update(silence_alert_minutes=0))),
        ("devices", "silence 1441 minutes", mut(devices, lambda d: d["devices"][0]["monitoring"].update(silence_alert_minutes=1441))),
        ("devices", "bad severity", mut(devices, lambda d: d["devices"][0]["monitoring"].update(severity="info"))),
        ("devices", "min EPS zero", mut(devices, lambda d: d["devices"][0]["monitoring"].update(expected_min_eps=0))),
        ("devices", "bad mute time", mut(devices, lambda d: d["devices"][0]["monitoring"].update(muted_until="tomorrow"))),
        ("devices", "impossible mute time", mut(devices, lambda d: d["devices"][0]["monitoring"].update(muted_until="2026-13-40T00:00:00Z"))),
        ("devices", "monitoring unknown key", mut(devices, lambda d: d["devices"][0]["monitoring"].update(foo=1))),
        ("devices", "nameless device shares source", mut(devices, lambda d: (
            d["devices"][0].update(parser=None),
            d["devices"][0]["identity"].update(reported_name=None),
            d["devices"][1]["identity"].update(source_addresses=["192.0.2.12"])))),
        ("devices", "device version above file", mut(devices, lambda d: d["devices"][0].update(config_version=99))),
        ("devices", "unknown tenant", mut(devices, lambda d: d["devices"][0].update(tenant_id="tenant-nope"))),
        ("devices", "bad timezone", mut(devices, lambda d: d["devices"][0]["timestamp_policy"].update(timezone="PKT+5"))),
        ("devices", "tz policy needs tz", mut(devices, lambda d: d["devices"][0]["timestamp_policy"].update(timezone=None))),
        ("devices", "invalid source ip", mut(devices, lambda d: d["devices"][0]["identity"].update(source_addresses=["192.0.2.300"]))),
        ("devices", "shared source across tenants", mut(devices, lambda d: (
            d["tenants"].append({"tenant_id": "tenant-other", "display_name": "x", "enabled": True}),
            d["devices"][1].update(tenant_id="tenant-other"),
            d["devices"][1]["identity"].update(source_addresses=["192.0.2.12"])))),
        ("devices", "admission missing", mut(devices, lambda d: d["devices"][0].pop("admission"))),
        ("devices", "admission unknown key", mut(devices, lambda d: d["devices"][0]["admission"].update(foo=1))),
        ("devices", "enabled without NAT pool", mut(devices, lambda d: d["devices"][0]["admission"].update(nat_pools=[]))),
        ("devices", "enabled without name", mut(devices, lambda d: d["devices"][0]["identity"].update(reported_name=None))),
        ("devices", "unknown name field", mut(devices, lambda d: d["devices"][0]["identity"].update(reported_name_field="app"))),
        ("devices", "name fields mixed on a source", mut(devices, lambda d: (
            d["devices"][0]["identity"].update(reported_name_field="hostname"),
            d["devices"][1]["identity"].update(source_addresses=list(d["devices"][0]["identity"]["source_addresses"]))))),
        ("devices", "NAT pool not a CIDR", mut(devices, lambda d: d["devices"][0]["admission"].update(nat_pools=["203.0.113.1"]))),
        ("devices", "NAT pool host bits", mut(devices, lambda d: d["devices"][0]["admission"].update(nat_pools=["203.0.113.193/29"]))),
        ("devices", "NAT pool too broad", mut(devices, lambda d: d["devices"][0]["admission"].update(nat_pools=["0.0.0.0/0"]))),
        ("devices", "NAT pool IPv6 not canonical", mut(devices, lambda d: d["devices"][0]["admission"].update(nat_pools=["2001:DB8::/48"]))),
        ("devices", "NAT pools overlap same device", mut(devices, lambda d: d["devices"][0]["admission"].update(
            nat_pools=["203.0.113.192/29", "203.0.113.192/30"]))),
        ("devices", "NAT pools overlap two devices", mut(devices, lambda d: d["devices"][1]["admission"].update(
            nat_pools=["203.0.113.192/32"]))),
        ("devices", "overlap with different groups", mut(devices, lambda d: (
            d["devices"][0]["admission"].update(shared_nat_pool_group="group-a"),
            d["devices"][1]["admission"].update(nat_pools=["203.0.113.192/32"], shared_nat_pool_group="group-b")))),
        ("devices", "subscriber range too broad", mut(devices, lambda d: d["devices"][0]["admission"].update(
            subscriber_ranges=["0.0.0.0/0"]))),
        ("devices", "skew out of range", mut(devices, lambda d: d["devices"][0]["admission"].update(
            clock_skew_tolerance_seconds=90000))),
        ("devices", "EPS threshold zero", mut(devices, lambda d: d["devices"][0]["admission"].update(expected_eps_max=0))),
        ("platform", "unknown admission mode", mut(platform, lambda d: d["admission"].update(mode="audit"))),
        ("platform", "admission missing", mut(platform, lambda d: d.pop("admission"))),
        ("platform", "default silence 0", mut(platform, lambda d: d["monitoring"].update(default_silence_alert_minutes=0))),
        ("platform", "bad notify address", mut(platform, lambda d: d["monitoring"]["notify_groups"].update(noc=["not-an-address"]))),
        ("platform", "late window missing", mut(platform, lambda d: d["ingest"].pop("late_window_seconds"))),
        ("platform", "shares not 100", mut(platform, lambda d: d["kafka"]["retention_shares"].update(raw=46))),
        ("platform", "wrong partitioner", mut(platform, lambda d: d["kafka"]["producer"].update(partitioner="random"))),
        ("platform", "no disk budget", mut(platform, lambda d: d["kafka"].pop("disk_budget_gib"))),
        ("platform", "unbounded queue", mut(platform, lambda d: d["kafka"]["producer"].update(queue_max_messages=0))),
        ("devices", "key buckets 0", mut(devices, lambda d: d["devices"][0].update(partitioning={"key_buckets": 0}))),
        ("devices", "key buckets 257", mut(devices, lambda d: d["devices"][0].update(partitioning={"key_buckets": 257}))),
        ("platform", "acks=1", mut(platform, lambda d: d["kafka"]["producer"].update(acks="1"))),
        ("platform", "auto commit", mut(platform, lambda d: d["kafka"]["consumer"].update(enable_auto_commit=True))),
        ("platform", "window 10 min", mut(platform, lambda d: d["segments"].update(window_minutes=10))),
        ("platform", "inline password", mut(platform, lambda d: d["catalog"].update(password="hunter2"))),
        ("platform", "unclean election", mut(platform, lambda d: d["kafka"].update(unclean_leader_election=True))),
        ("platform", "target > max", mut(platform, lambda d: d["segments"].update(target_file_size_mib=600))),
        ("platform", "inprogress elsewhere", mut(platform, lambda d: d["storage"].update(inprogress_dir="/tmp/x"))),
        ("platform", "multi-node prod rf=1", mut(platform, lambda d: d.update(deployment="multi_node"))),
        ("platform", "multi-node prod plaintext", mut(platform, lambda d: (
            d.update(deployment="multi_node"),
            d["kafka"].update(replication_factor=3, min_insync_replicas=2,
                              bootstrap_servers=["k1.invalid:9092", "k2.invalid:9092", "k3.invalid:9092"])))),
        ("platform", "single-host rf=3", mut(platform, lambda d: d["kafka"].update(replication_factor=3))),
        ("platform", "single-host two brokers", mut(platform, lambda d: d["kafka"].update(
            bootstrap_servers=["127.0.0.1:9092", "127.0.0.1:9093"]))),
        ("platform", "single-host remote broker", mut(platform, lambda d: (
            d["kafka"].update(bootstrap_servers=["kafka.invalid:9093"]),
            d["kafka"]["security"].update(protocol="ssl")))),
        ("platform", "plaintext off loopback", mut(platform, lambda d: d["kafka"].update(
            bootstrap_servers=["192.0.2.10:9092"]))),
        ("platform", "catalog remote no TLS", mut(platform, lambda d: d["catalog"].update(host="catalog.invalid"))),
        ("platform", "retention mismatch", mut(platform, lambda d: d["retention"].update(kafka_hours=72))),
        ("platform", "unknown deployment", mut(platform, lambda d: d.update(deployment="cluster"))),
        ("platform", "api off loopback", mut(platform, lambda d: d["api"].update(listen="0.0.0.0:9660"))),
        ("platform", "api metrics off loopback", mut(platform, lambda d: d["api"].update(metrics_listen="192.0.2.1:9650"))),
        ("platform", "api one port twice", mut(platform, lambda d: d["api"].update(metrics_listen="127.0.0.1:9660"))),
        ("platform", "api unknown key", mut(platform, lambda d: d["api"].update(debug_endpoints=True))),
        ("platform", "api key missing", mut(platform, lambda d: d["api"].pop("shutdown_seconds"))),
        ("platform", "api body 0 bytes", mut(platform, lambda d: d["api"].update(max_request_bytes=0))),
        ("platform", "api unknown log level", mut(platform, lambda d: d["api"].update(log_level="trace"))),
        ("platform", "api header wait > request", mut(platform, lambda d: d["api"].update(
            read_header_timeout_ms=40000, read_timeout_seconds=30))),
        ("platform", "api as the writer's login", mut(platform, lambda d: d["api"].update(user="isp_log_writer"))),
        ("platform", "api password file relative", mut(platform, lambda d: d["api"].update(
            password_file="secrets/api-password"))),
        ("platform", "api pool of 0", mut(platform, lambda d: d["api"].update(db_max_connections=0))),
        ("platform", "api 17 hashes at once", mut(platform, lambda d: d["api"].update(password_hashes_at_once=17))),
        ("platform", "api idle > absolute", mut(platform, lambda d: d["api"].update(
            session_idle_minutes=481, session_absolute_hours=8))),
        ("platform", "api cap < per user", mut(platform, lambda d: d["api"].update(sessions_max=2, sessions_per_user=3))),
        ("platform", "api 25-hour session", mut(platform, lambda d: d["api"].update(session_absolute_hours=25))),
        ("rules", "unknown check", mut(rules, lambda d: d["rules"][0].update(check="free_form_query"))),
        ("rules", "expression field", mut(rules, lambda d: d["rules"][0].update(expr="rate(x[5m]) > 1"))),
        ("rules", "duplicate id", mut(rules, lambda d: d["rules"][1].update(id=d["rules"][0]["id"]))),
        ("rules", "inhibits unknown alert", mut(rules, lambda d: d["rules"][0].update(inhibits=["NoSuchAlert"]))),
        ("rules", "per_device on a disk", mut(rules, lambda d: d["rules"][-1].update(severity="per_device"))),
        ("rules", "version 2", mut(rules, lambda d: d.update(version=2))),
        ("rules", "no notify group", mut(rules, lambda d: d["rules"][0].update(notify=[]))),
    ]
    schemas = {kind: ROOT / schema for _, schema, kind in PAIRS}
    failed = 0
    for kind, name, doc in cases:
        errs = validate(doc, schemas[kind], kind)
        status = "rejected" if errs else "ACCEPTED (BUG)"
        if not errs:
            failed += 1
        print(f"  self-test {kind:8} {name:30} -> {status}")
    print(f"self-test: {len(cases) - failed}/{len(cases)} broken configs rejected")

    # Valid variants must stay accepted, so the rules cannot pass by rejecting everything.
    accepted = [
        ("explicitly shared NAT pool", mut(devices, lambda d: (
            d["devices"][0]["admission"].update(shared_nat_pool_group="group-a"),
            d["devices"][1]["admission"].update(nat_pools=["203.0.113.192/32"], shared_nat_pool_group="group-a")))),
        ("no subscriber ranges", mut(devices, lambda d: d["devices"][0]["admission"].update(subscriber_ranges=[]))),
        ("IPv6 NAT pool", mut(devices, lambda d: d["devices"][0]["admission"].update(nat_pools=["2001:db8:1::/48"]))),
        ("no EPS threshold", mut(devices, lambda d: d["devices"][0]["admission"].update(expected_eps_max=None))),
        ("enabled with no parser yet", mut(devices, lambda d: (
            d["devices"][0].update(parser=None),
            d["devices"][0]["identity"].update(reported_name=None),
            d["devices"][0]["admission"].update(nat_pools=[])))),
        ("no monitoring block", mut(devices, lambda d: d["devices"][0].pop("monitoring"))),
        ("muted device", mut(devices, lambda d: d["devices"][0]["monitoring"].update(muted_until="2026-11-22T06:00:00+05:00"))),
    ]
    wrongly_rejected = 0
    for name, doc in accepted:
        errs = validate(doc, schemas["devices"], "devices")
        if errs:
            wrongly_rejected += 1
        print(f"  self-test devices  {name:30} -> {'REJECTED (BUG): ' + errs[0] if errs else 'accepted'}")
    print(f"self-test: {len(accepted) - wrongly_rejected}/{len(accepted)} valid variants accepted")
    cross_cases = [
        ("unknown notify group", mut(devices, lambda d: d["devices"][0]["monitoring"].update(notify=["nobody"])), platform),
        ("skew above late window", devices, mut(platform, lambda d: d["ingest"].update(late_window_seconds=10))),
    ]
    missed = 0
    for name, dev_doc, plat_doc in cross_cases:
        errs = cross_check_both(dev_doc, plat_doc)
        missed += not errs
        print(f"  self-test both     {name:30} -> {'rejected' if errs else 'ACCEPTED (BUG)'}")
    errs = cross_check_rules_platform(mut(rules, lambda d: d["rules"][0].update(notify=["nobody"])), platform)
    missed += not errs
    print(f"  self-test rules    {'unknown notify group':30} -> {'rejected' if errs else 'ACCEPTED (BUG)'}")
    return 1 if failed or wrongly_rejected or missed else 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        return self_test()
    rc = 0
    for cfg, schema, kind in PAIRS:
        errs = validate(load_yaml(ROOT / cfg), ROOT / schema, kind)
        if errs:
            rc = 1
            for e in errs:
                print(f"FAIL {cfg}: {e}")
        else:
            print(f"ok   {cfg} (schema {schema} + cross-checks)")
    errs = cross_check_both(load_yaml(ROOT / PAIRS[0][0]), load_yaml(ROOT / PAIRS[1][0]))
    errs += cross_check_rules_platform(load_yaml(ROOT / PAIRS[2][0]), load_yaml(ROOT / PAIRS[1][0]))
    for e in errs:
        rc = 1
        print(f"FAIL across files: {e}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
