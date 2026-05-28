#!/usr/bin/env python3
"""
test_eh_oauth.py
----------------
Smoke-test a Kafka SASL/OAUTHBEARER connection string against Azure Event Hubs.

Parses the one-line connection string emitted by setup_eh_oauthbearer.sh
(or a Confluent-style multi-line client.properties), fetches an AAD token
via client-credentials, produces N test messages, then optionally consumes
them back.

Usage:
    python3 test_eh_oauth.py \
        --conn-str "bootstrap.servers=...;security.protocol=...;..." \
        --topic myhub \
        --count 5 \
        --consume
"""
import argparse
import json
import os
import re
import sys
import time
import uuid

import requests
from confluent_kafka import Producer, Consumer, KafkaException


# ----------------------------- parsing -------------------------------------

JAAS_KV_RE = re.compile(r'(\w+)="([^"]*)"')


def parse_conn_str(cs: str) -> dict:
    """Split a one-line ;-separated Kafka connection string into a dict.

    The sasl.jaas.config value contains spaces and quotes; we capture it raw
    and additionally pull out clientId / clientSecret / scope from inside it.
    """
    cfg = {}
    # protect quoted regions (jaas.config is not safe to split on raw ;)
    # strategy: split on ';' but rejoin tokens until quotes balance
    parts, buf, in_quote = [], "", False
    for ch in cs:
        if ch == '"':
            in_quote = not in_quote
            buf += ch
        elif ch == ";" and not in_quote:
            if buf.strip():
                parts.append(buf.strip())
            buf = ""
        else:
            buf += ch
    if buf.strip():
        parts.append(buf.strip())

    for p in parts:
        if "=" not in p:
            continue
        k, v = p.split("=", 1)
        cfg[k.strip()] = v.strip()

    # extract clientId / clientSecret / scope from jaas.config
    jaas = cfg.get("sasl.jaas.config", "")
    for k, v in JAAS_KV_RE.findall(jaas):
        cfg[f"_jaas_{k}"] = v
    return cfg


# ----------------------------- oauth ---------------------------------------

def make_oauth_cb(token_url: str, client_id: str, client_secret: str, scope: str):
    """Return a confluent-kafka oauth_cb(oauth_cb) callable.

    confluent-kafka calls it with the value of oauth_cb_config (a str);
    we ignore it and just do client-credentials.
    """
    def _cb(_oauth_config):
        r = requests.post(
            token_url,
            data={
                "grant_type":    "client_credentials",
                "client_id":     client_id,
                "client_secret": client_secret,
                "scope":         scope,
            },
            timeout=15,
        )
        r.raise_for_status()
        d = r.json()
        # confluent-kafka expects (token, expiry_unix_seconds)
        return d["access_token"], time.time() + int(d["expires_in"])
    return _cb


def decode_jwt_payload(tok: str) -> dict:
    import base64
    p = tok.split(".")[1]
    p += "=" * (-len(p) % 4)
    return json.loads(base64.urlsafe_b64decode(p))


# ----------------------------- main ----------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--conn-str", required=True,
                    help="single-line Kafka SASL/OAUTHBEARER connection string")
    ap.add_argument("--topic", required=True, help="Event Hub name")
    ap.add_argument("--count", type=int, default=3, help="messages to produce")
    ap.add_argument("--consume", action="store_true",
                    help="also consume messages back from a fresh group")
    ap.add_argument("--consume-timeout", type=float, default=15.0)
    args = ap.parse_args()

    cfg = parse_conn_str(args.conn_str)

    bootstrap = cfg.get("bootstrap.servers")
    token_url = cfg.get("sasl.oauthbearer.token.endpoint.url")
    client_id = cfg.get("_jaas_clientId")
    client_secret = cfg.get("_jaas_clientSecret")
    scope = cfg.get("_jaas_scope")

    missing = [n for n, v in {
        "bootstrap.servers": bootstrap,
        "sasl.oauthbearer.token.endpoint.url": token_url,
        "clientId":     client_id,
        "clientSecret": client_secret,
        "scope":        scope,
    }.items() if not v]
    if missing:
        sys.exit(f"connection string missing fields: {missing}")

    print(f"bootstrap = {bootstrap}")
    print(f"token url = {token_url}")
    print(f"client id = {client_id}")
    print(f"scope     = {scope}")
    print(f"topic     = {args.topic}")

    # one-shot token fetch + claim dump (sanity check)
    print("\n--- fetching token (sanity check) ---")
    tok, exp = make_oauth_cb(token_url, client_id, client_secret, scope)(None)
    claims = decode_jwt_payload(tok)
    for k in ("aud", "iss", "appid", "tid", "exp"):
        print(f"  {k:6} = {claims.get(k)}")
    print(f"  expires in {int(exp - time.time())} s")

    oauth_cb = make_oauth_cb(token_url, client_id, client_secret, scope)

    common_conf = {
        "bootstrap.servers":  bootstrap,
        "security.protocol":  "SASL_SSL",
        "sasl.mechanism":     "OAUTHBEARER",
        "oauth_cb":           oauth_cb,
        # speed up errors during smoke-test
        "socket.timeout.ms":  20000,
        "message.timeout.ms": 30000,
    }

    # ---- produce ----------------------------------------------------------
    print(f"\n--- producing {args.count} messages ---")
    p = Producer(common_conf)
    delivered = {"ok": 0, "fail": 0}

    def on_delivery(err, msg):
        if err is not None:
            delivered["fail"] += 1
            print(f"  DELIVERY FAILED: {err}")
        else:
            delivered["ok"] += 1
            print(f"  delivered to {msg.topic()}[{msg.partition()}]@{msg.offset()} "
                  f"key={msg.key()!r} ({len(msg.value())} bytes)")

    run_id = uuid.uuid4().hex[:8]
    for i in range(args.count):
        payload = {
            "run":  run_id,
            "i":    i,
            "ts":   time.time(),
            "src":  "test_eh_oauth.py",
            "host": os.uname().nodename,
        }
        p.produce(
            args.topic,
            key=f"{run_id}-{i}".encode(),
            value=json.dumps(payload).encode(),
            on_delivery=on_delivery,
        )
        p.poll(0)

    p.flush(20)
    print(f"produce summary: ok={delivered['ok']} fail={delivered['fail']}")
    if delivered["fail"]:
        sys.exit(2)

    # ---- consume ----------------------------------------------------------
    if not args.consume:
        return

    group = f"smoke-test-{run_id}"
    print(f"\n--- consuming (group={group}, up to {args.consume_timeout}s) ---")
    c = Consumer({
        **common_conf,
        "group.id":           group,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe([args.topic])

    deadline = time.time() + args.consume_timeout
    got = 0
    seen_keys = set()
    while time.time() < deadline and got < args.count:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"  consumer error: {msg.error()}")
            continue
        key = (msg.key() or b"").decode("utf-8", "replace")
        val = (msg.value() or b"").decode("utf-8", "replace")
        if key.startswith(run_id):
            seen_keys.add(key)
            got += 1
            print(f"  consumed [{msg.partition()}]@{msg.offset()} key={key} -> {val[:120]}")
    c.close()
    print(f"consume summary: saw {got}/{args.count} of our run_id keys")


if __name__ == "__main__":
    main()
