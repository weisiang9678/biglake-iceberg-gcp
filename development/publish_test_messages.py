"""Publish sample Debezium CDC messages to a Pub/Sub emulator topic.

Usage:
    PUBSUB_EMULATOR_HOST=localhost:8085 PUBSUB_PROJECT_ID=test-project \
        python scripts/publish_test_messages.py
"""

import json
import logging
import os
import time
from datetime import datetime, timezone

from google.cloud import pubsub_v1

logger = logging.getLogger(__name__)

SAMPLE_USERS: list[dict] = [
    {
        "id": 101,
        "name": "Alice Smith",
        "email": "alice@example.com",
        "department": "Engineering",
        "country": "MY",
        "status": "active",
    },
    {
        "id": 102,
        "name": "Bob Jones",
        "email": "bob@example.com",
        "department": "Sales",
        "country": "SG",
        "status": "active",
    },
    {
        "id": 103,
        "name": "Carol White",
        "email": "carol@example.com",
        "department": "Engineering",
        "country": "US",
        "status": "active",
    },
    {
        "id": 104,
        "name": "Dave Brown",
        "email": "dave@example.com",
        "department": "Marketing",
        "country": "MY",
        "status": "active",
    },
    {
        "id": 105,
        "name": "Eve Davis",
        "email": "eve@example.com",
        "department": "Sales",
        "country": "SG",
        "status": "active",
    },
    {
        "id": 106,
        "name": "Frank Lee",
        "email": "frank@example.com",
        "department": "Finance",
        "country": "JP",
        "status": "active",
    },
    {
        "id": 107,
        "name": "Grace Tan",
        "email": "grace@example.com",
        "department": "HR",
        "country": "MY",
        "status": "active",
    },
    {
        "id": 108,
        "name": "Hank Kim",
        "email": "hank@example.com",
        "department": "Engineering",
        "country": "US",
        "status": "active",
    },
    {
        "id": 109,
        "name": "Ivy Chen",
        "email": "ivy@example.com",
        "department": "Product",
        "country": "SG",
        "status": "active",
    },
    {
        "id": 110,
        "name": "Jack Patel",
        "email": "jack@example.com",
        "department": "Data",
        "country": "IN",
        "status": "active",
    },
]


def _build_debezium_payload(
    *,
    op: str,
    user_id: int,
    name: str,
    email: str,
    department: str,
    country: str,
    status: str,
    ts_ms: int,
) -> dict:
    """Build a Debezium CDC envelope matching the users table schema.

    Args:
        op: CDC operation type ("c", "u", "d").
        user_id: User primary key.
        name: User name.
        email: User email.
        department: Organizational department.
        country: ISO 3166-1 alpha-2 country code.
        status: Account status.
        ts_ms: Event timestamp in milliseconds.

    Returns:
        Debezium CDC envelope as a dictionary.
    """
    now = datetime.now(tz=timezone.utc).isoformat()
    after = (
        {
            "id": user_id,
            "name": name,
            "email": email,
            "department": department,
            "country": country,
            "status": status,
            "created_at": now,
            "updated_at": now,
        }
        if op != "d"
        else None
    )
    before = (
        {
            "id": user_id,
            "name": name,
            "email": f"old_{email}",
            "department": department,
            "country": country,
            "status": status,
            "created_at": now,
            "updated_at": now,
        }
        if op in ("u", "d")
        else None
    )

    return {
        "schema": {},
        "payload": {
            "before": before,
            "after": after,
            "source": {
                "version": "2.5.0.Final",
                "connector": "postgresql",
                "name": "cdc_pipeline",
                "ts_ms": ts_ms,
                "db": "app_db",
                "schema": "public",
                "table": "users",
            },
            "op": op,
            "ts_ms": ts_ms,
        },
    }


def _publish_event(
    *,
    publisher: pubsub_v1.PublisherClient,
    topic_path: str,
    payload: dict,
    op: str,
    user_id: int,
) -> None:
    """Publish a single CDC event and log it."""
    data = json.dumps(payload).encode("utf-8")
    future = publisher.publish(topic_path, data=data, operation=op, table="users")
    message_id = future.result()
    logging.info(
        msg={
            "event": "Published CDC message",
            "payload": {"message_id": message_id, "op": op, "user_id": user_id},
        },
    )


def publish_sample_messages(
    *,
    project_id: str,
    topic_id: str,
    count: int = 10,
) -> None:
    """Publish a deterministic CDC scenario to a Pub/Sub topic.

    Scenario (regardless of ``count``):
      1. INSERT 10 new users (id 101-110)
      2. UPDATE 4 users — promotions, transfers, status changes
      3. DELETE 2 users — offboarded

    Expected final state: 8 rows (10 inserted - 2 deleted), with 4 updated.

    Args:
        project_id: GCP project ID (or emulator project).
        topic_id: Pub/Sub topic ID.
        count: Ignored (kept for backward compatibility).
    """
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project_id, topic_id)
    _ensure_topic_exists(publisher=publisher, topic_path=topic_path)

    # --- Phase 1: INSERT all 10 users ---
    logging.info("--- Phase 1: INSERT 10 users (id 101-110) ---")
    for user in SAMPLE_USERS:
        ts_ms = int(time.time() * 1000)
        payload = _build_debezium_payload(
            op="c",
            user_id=user["id"],
            name=user["name"],
            email=user["email"],
            department=user["department"],
            country=user["country"],
            status=user["status"],
            ts_ms=ts_ms,
        )
        _publish_event(
            publisher=publisher,
            topic_path=topic_path,
            payload=payload,
            op="c",
            user_id=user["id"],
        )

    # --- Phase 2: UPDATE 4 users ---
    logging.info("--- Phase 2: UPDATE 4 users ---")
    updates = [
        # Alice transferred from Engineering → Product, relocated MY → SG
        {
            "id": 101,
            "name": "Alice Smith",
            "email": "alice@example.com",
            "department": "Product",
            "country": "SG",
            "status": "active",
        },
        # Bob promoted, same department
        {
            "id": 102,
            "name": "Bob Jones",
            "email": "bob.jones@example.com",
            "department": "Sales",
            "country": "SG",
            "status": "active",
        },
        # Carol suspended
        {
            "id": 103,
            "name": "Carol White",
            "email": "carol@example.com",
            "department": "Engineering",
            "country": "US",
            "status": "suspended",
        },
        # Jack changed department Data → Engineering
        {
            "id": 110,
            "name": "Jack Patel",
            "email": "jack@example.com",
            "department": "Engineering",
            "country": "IN",
            "status": "active",
        },
    ]
    for upd in updates:
        ts_ms = int(time.time() * 1000)
        payload = _build_debezium_payload(
            op="u",
            user_id=upd["id"],
            name=upd["name"],
            email=upd["email"],
            department=upd["department"],
            country=upd["country"],
            status=upd["status"],
            ts_ms=ts_ms,
        )
        _publish_event(
            publisher=publisher,
            topic_path=topic_path,
            payload=payload,
            op="u",
            user_id=upd["id"],
        )

    # --- Phase 3: DELETE 2 users (offboarded) ---
    logging.info("--- Phase 3: DELETE 2 users (id 106, 107) ---")
    deletes = [
        {
            "id": 106,
            "name": "Frank Lee",
            "email": "frank@example.com",
            "department": "Finance",
            "country": "JP",
            "status": "active",
        },
        {
            "id": 107,
            "name": "Grace Tan",
            "email": "grace@example.com",
            "department": "HR",
            "country": "MY",
            "status": "active",
        },
    ]
    for d in deletes:
        ts_ms = int(time.time() * 1000)
        payload = _build_debezium_payload(
            op="d",
            user_id=d["id"],
            name=d["name"],
            email=d["email"],
            department=d["department"],
            country=d["country"],
            status=d["status"],
            ts_ms=ts_ms,
        )
        _publish_event(
            publisher=publisher,
            topic_path=topic_path,
            payload=payload,
            op="d",
            user_id=d["id"],
        )

    logging.info(
        msg={
            "event": "Completed publishing CDC scenario",
            "payload": {
                "inserts": len(SAMPLE_USERS),
                "updates": len(updates),
                "deletes": len(deletes),
                "expected_final_rows": len(SAMPLE_USERS) - len(deletes),
                "topic": topic_path,
            },
        },
    )


def _ensure_topic_exists(
    *,
    publisher: pubsub_v1.PublisherClient,
    topic_path: str,
) -> None:
    """Create the topic if it does not exist (useful for emulator).

    Args:
        publisher: Pub/Sub publisher client.
        topic_path: Fully qualified topic path.
    """
    try:
        publisher.get_topic(topic=topic_path)
    except Exception:
        publisher.create_topic(name=topic_path)
        logging.info(
            msg={
                "event": "Created topic",
                "payload": {"topic": topic_path},
            },
        )


def main() -> None:
    """Entry point for CLI execution."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    project_id = os.environ.get("PUBSUB_PROJECT_ID", "test-project")
    topic_id = os.environ.get("PUBSUB_TOPIC_ID", "cdc-events")

    emulator_host = os.environ.get("PUBSUB_EMULATOR_HOST")
    if not emulator_host:
        logging.warning(
            msg={
                "event": "PUBSUB_EMULATOR_HOST not set",
                "payload": {
                    "hint": "Set PUBSUB_EMULATOR_HOST=localhost:8085 for local dev",
                },
            },
        )

    publish_sample_messages(
        project_id=project_id,
        topic_id=topic_id,
        count=10,
    )


if __name__ == "__main__":
    main()
