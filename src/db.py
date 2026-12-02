import datetime
from typing import Any
from urllib.parse import quote_plus

import certifi
from pymongo import MongoClient, UpdateOne
from pymongo.collection import Collection
from pymongo.errors import OperationFailure, PyMongoError

from src.config import (
    MONGO_ATLAS_DB,
    MONGO_ATLAS_URI,
    MONGO_DEMO_DB,
    MONGO_LOCAL_DB,
    MONGO_LOCAL_HOST,
    MONGO_LOCAL_PASSWORD,
    MONGO_LOCAL_PORT,
    MONGO_LOCAL_TLS_CA,
    MONGO_LOCAL_USER,
)


def get_local_client(timeout_ms: int = 5000) -> MongoClient:
    """Connect to the local Docker MongoDB instance using mandatory TLS and SCRAM auth."""
    if not MONGO_LOCAL_TLS_CA.exists():
        raise FileNotFoundError(
            f"Brak certyfikatu CA: {MONGO_LOCAL_TLS_CA}. Uruchom najpierw: python main.py setup-certs"
        )

    user = quote_plus(MONGO_LOCAL_USER)
    pwd = quote_plus(MONGO_LOCAL_PASSWORD)
    uri = (
        f"mongodb://{user}:{pwd}@{MONGO_LOCAL_HOST}:{MONGO_LOCAL_PORT}/"
        f"?authSource=admin&authMechanism=SCRAM-SHA-256"
    )
    client = MongoClient(
        uri,
        tls=True,
        tlsCAFile=str(MONGO_LOCAL_TLS_CA),
        serverSelectionTimeoutMS=timeout_ms,
    )
    client.admin.command("ping")
    return client


def get_atlas_client(timeout_ms: int = 10000) -> MongoClient:
    """Connect to MongoDB Atlas cloud cluster using TLS (certifi CA) and SCRAM auth."""
    if not MONGO_ATLAS_URI:
        raise ValueError(
            "Brak MONGO_ATLAS_URI w pliku .env. Wklej swoj connection string z MongoDB Atlas."
        )
    client = MongoClient(
        MONGO_ATLAS_URI,
        tls=True,
        tlsCAFile=certifi.where(),
        serverSelectionTimeoutMS=timeout_ms,
    )
    client.admin.command("ping")
    return client


def is_atlas_configured() -> bool:
    return bool(MONGO_ATLAS_URI)


def get_local_db(client: MongoClient, demo: bool = False):
    return client[MONGO_DEMO_DB if demo else MONGO_LOCAL_DB]


def get_atlas_db(client: MongoClient):
    return client[MONGO_ATLAS_DB]


def ensure_local_indexes(db) -> None:
    db["mr_openings"].create_index([("eco", 1), ("total_games", -1)])
    db["mr_openings"].create_index([("avg_elo", -1)])
    db["mr_elo_time"].create_index([("elo_bucket", 1), ("time_category", 1)])
    db["mr_elo_diff"].create_index([("diff_bucket", 1)])
    db["etl_metadata"].create_index([("run_id", 1)], unique=True)


def ensure_atlas_indexes(db) -> None:
    db["scraped_eco_catalog"].create_index([("volume", 1)])
    db["enriched_openings"].create_index([("volume", 1), ("total_games", -1)])
    db["enriched_openings"].create_index([("eco", 1)])
    db["eco_volume_summary"].create_index([("total_games", -1)])


def bulk_upsert(collection: Collection, docs: list[dict[str, Any]]) -> dict[str, int]:
    """Idempotent bulk upsert using deterministic _id keys.

    Repeated runs with identical documents result in 0 duplicates and 0 modifications.
    """
    if not docs:
        return {
            "total_input": 0,
            "upserted": 0,
            "matched": 0,
            "modified": 0,
            "collection_count": collection.count_documents({}),
        }

    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    ops = []
    for doc in docs:
        if "_id" not in doc:
            raise ValueError("Kazdy dokument do bulk_upsert musi miec deterministyczne pole '_id'.")
        payload = {k: v for k, v in doc.items() if k not in ("_id", "inserted_at")}
        ops.append(
            UpdateOne(
                {"_id": doc["_id"]},
                {"$set": payload, "$setOnInsert": {"inserted_at": now_iso}},
                upsert=True,
            )
        )

    result = collection.bulk_write(ops, ordered=False)
    return {
        "total_input": len(docs),
        "upserted": result.upserted_count,
        "matched": result.matched_count,
        "modified": result.modified_count,
        "collection_count": collection.count_documents({}),
    }


def verify_local_security() -> dict[str, Any]:
    """Verify that local MongoDB rejects unencrypted and unauthenticated access while accepting TLS+Auth."""
    report: dict[str, Any] = {
        "plaintext_rejected": False,
        "noauth_rejected": False,
        "tls_auth_ok": False,
    }

    # 1. Verify server is actually up and accepts TLS + SCRAM-SHA-256 first (avoids false positives when down)
    try:
        client = get_local_client(timeout_ms=4000)
        try:
            db = get_local_db(client)
            cols = db.list_collection_names()
            report["tls_auth_ok"] = True
            report["collections"] = cols
        finally:
            client.close()
    except Exception as exc:
        report["error"] = str(exc)
        return report

    # 2. Plaintext connection (tls=False) must be rejected by --tlsMode requireTLS
    plain = None
    try:
        plain = MongoClient(
            f"mongodb://{MONGO_LOCAL_HOST}:{MONGO_LOCAL_PORT}/",
            tls=False,
            serverSelectionTimeoutMS=2500,
        )
        plain.admin.command("ping")
        report["plaintext_rejected"] = False
    except PyMongoError:
        report["plaintext_rejected"] = True
    finally:
        if plain is not None:
            plain.close()

    # 3. TLS without credentials must be rejected with OperationFailure (Unauthorized)
    noauth = None
    try:
        noauth = MongoClient(
            f"mongodb://{MONGO_LOCAL_HOST}:{MONGO_LOCAL_PORT}/",
            tls=True,
            tlsCAFile=str(MONGO_LOCAL_TLS_CA),
            serverSelectionTimeoutMS=2500,
        )
        noauth[MONGO_LOCAL_DB].list_collection_names()
        report["noauth_rejected"] = False
    except OperationFailure:
        report["noauth_rejected"] = True
    except PyMongoError:
        report["noauth_rejected"] = False
    finally:
        if noauth is not None:
            noauth.close()

    return report
