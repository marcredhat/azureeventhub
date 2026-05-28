#!/usr/bin/env python3
"""
test_eh_oauth_amqp.py
---------------------
AMQP (port 5671) smoke-test for Event Hubs using AAD client-credentials.
Works on Basic SKU namespaces (unlike the Kafka surface on port 9093,
which requires Standard+).

Reuses the same client_id / client_secret / tenant_id that were baked
into the Kafka SASL/OAUTHBEARER connection string. The SP must have a
data-plane role on the hub (Data Sender to produce, Data Receiver to
consume, Data Owner for both).

Usage:
    python3 test_eh_oauth_amqp.py \
        --namespace mynamespace \
        --hub       myhub \
        --tenant-id     <TENANT_ID> \
        --client-id     <CLIENT_ID> \
        --client-secret <CLIENT_SECRET> \
        --count 5 --consume

If --consume is given, the consumer starts BEFORE the producer and waits
up to --consume-timeout seconds for new messages tagged with our run id.
"""
import argparse
import json
import os
import sys
import time
import uuid
from threading import Event, Thread

from azure.identity import ClientSecretCredential
from azure.eventhub import EventHubProducerClient, EventHubConsumerClient, EventData


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--namespace", required=True,
                    help="Event Hubs namespace (e.g. mynamespace)")
    ap.add_argument("--hub", required=True, help="Event Hub name")
    ap.add_argument("--tenant-id", required=True)
    ap.add_argument("--client-id", required=True)
    ap.add_argument("--client-secret", required=True)
    ap.add_argument("--count", type=int, default=5)
    ap.add_argument("--consume", action="store_true")
    ap.add_argument("--consume-timeout", type=float, default=30.0)
    ap.add_argument("--consumer-group", default="$Default")
    args = ap.parse_args()

    fqdn = f"{args.namespace}.servicebus.windows.net"
    run_id = uuid.uuid4().hex[:8]

    print(f"fqdn         = {fqdn}")
    print(f"hub          = {args.hub}")
    print(f"tenant_id    = {args.tenant_id}")
    print(f"client_id    = {args.client_id}")
    print(f"consumer_grp = {args.consumer_group}")
    print(f"run_id       = {run_id}")

    cred = ClientSecretCredential(
        tenant_id=args.tenant_id,
        client_id=args.client_id,
        client_secret=args.client_secret,
    )

    # ----- optional consumer (run first so it sees our produced events) ----
    seen = []
    stop = Event()
    consumer = None
    cthread = None

    if args.consume:
        consumer = EventHubConsumerClient(
            fully_qualified_namespace=fqdn,
            eventhub_name=args.hub,
            consumer_group=args.consumer_group,
            credential=cred,
        )

        def on_event(partition_context, event):
            try:
                body = b"".join(event.body).decode("utf-8", "replace")
            except Exception:
                body = repr(event.body_as_str(encoding="utf-8"))
            try:
                payload = json.loads(body)
                if payload.get("run") != run_id:
                    return
            except Exception:
                return
            seen.append(payload)
            print(f"  consumed p={partition_context.partition_id} "
                  f"offset={event.offset} seq={event.sequence_number} "
                  f"i={payload.get('i')} body={body[:120]}")

        def receive_loop():
            try:
                consumer.receive(
                    on_event=on_event,
                    starting_position="@latest",
                )
            except Exception as e:  # noqa: BLE001
                if not stop.is_set():
                    print(f"  consumer error: {e}")

        print(f"\n--- starting consumer (group={args.consumer_group}) ---")
        cthread = Thread(target=receive_loop, daemon=True)
        cthread.start()
        # let the consumer settle on @latest so it doesn't miss our events
        time.sleep(5)

    # ----- produce ----------------------------------------------------------
    print(f"\n--- producing {args.count} messages via AMQP ---")
    producer = EventHubProducerClient(
        fully_qualified_namespace=fqdn,
        eventhub_name=args.hub,
        credential=cred,
    )

    try:
        with producer:
            batch = producer.create_batch()
            for i in range(args.count):
                payload = {
                    "run":  run_id,
                    "i":    i,
                    "ts":   time.time(),
                    "src":  "test_eh_oauth_amqp.py",
                    "host": os.uname().nodename,
                }
                ev = EventData(json.dumps(payload))
                ev.properties = {"run_id": run_id, "i": i}
                try:
                    batch.add(ev)
                except ValueError:
                    producer.send_batch(batch)
                    batch = producer.create_batch()
                    batch.add(ev)
            producer.send_batch(batch)
        print(f"  produced {args.count} events to {fqdn}/{args.hub}")
    except Exception as e:  # noqa: BLE001
        print(f"  PRODUCE FAILED: {e}")
        if cthread:
            stop.set()
            consumer.close()
        sys.exit(2)

    # ----- wait for consumer to drain --------------------------------------
    if args.consume:
        deadline = time.time() + args.consume_timeout
        while time.time() < deadline and len(seen) < args.count:
            time.sleep(0.5)
        stop.set()
        try:
            consumer.close()
        except Exception:
            pass
        print(f"\nconsume summary: saw {len(seen)}/{args.count} of our run_id events")
        if len(seen) < args.count:
            sys.exit(3)

    print("\nOK")


if __name__ == "__main__":
    main()
