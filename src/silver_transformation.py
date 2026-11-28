import sys
from pathlib import Path

# Add project root to Python search path
sys.path.append(str(Path(__file__).resolve().parent.parent))

import glob
import json
from datetime import datetime, timezone
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from config.settings import BRONZE_PATH, SILVER_PATH

# Define Strict Silver Schema (Schema Enforcement)
SILVER_SCHEMA = pa.schema([
    ("transaction_id", pa.string()),
    ("card_display", pa.string()),
    ("card_token_hash", pa.string()),
    ("merchant_name", pa.string()),
    ("merchant_mcc", pa.string()),
    ("merchant_country", pa.string()),
    ("amount_usd", pa.float64()),
    ("currency", pa.string()),
    ("timestamp", pa.string()),
    ("status", pa.string()),
    ("silver_processed_at", pa.string()),
    ("batch_id", pa.string())
])

def run_silver_transformation() -> None:
    """Reads raw JSONs from Bronze, cleanses, validates, and MERGEs into Silver Delta Table."""
    raw_files = sorted(glob.glob(str(BRONZE_PATH / "raw_transactions_batch_*.json")))
    if not raw_files:
        print("⚠️ [Silver Layer] No Bronze batch files found. Run bronze_ingestion.py first.")
        return

    all_records = []
    for file_path in raw_files:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            batch_id = data["audit_metadata"]["batch_id"]
            for txn in data["payload"]:
                all_records.append({
                    "transaction_id": str(txn["transaction_id"]).strip(),
                    "card_display": str(txn["card_display"]).strip(),
                    "card_token_hash": str(txn["card_token_hash"]).strip(),
                    "merchant_name": str(txn["merchant_name"]).strip(),
                    "merchant_mcc": str(txn["merchant_mcc"]).strip(),
                    "merchant_country": str(txn["merchant_country"]).strip().upper(),
                    "amount_usd": float(txn.get("amount_usd", 0.0)),
                    "currency": str(txn.get("currency", "USD")).upper(),
                    "timestamp": str(txn["timestamp"]),
                    "status": str(txn["status"]).upper(),
                    "silver_processed_at": datetime.now(timezone.utc).isoformat(),
                    "batch_id": batch_id
                })

    df = pd.DataFrame(all_records)

    # 1. Financial Sanity Check: Drop any invalid/negative transactions
    df_clean = df[df["amount_usd"] > 0]

    # 2. Deduplication: Keep the most recent record per transaction_id
    df_clean = df_clean.sort_values(by="timestamp").drop_duplicates(subset=["transaction_id"], keep="last")

    # Convert to PyArrow Table with strict schema enforcement
    arrow_table = pa.Table.from_pandas(df_clean, schema=SILVER_SCHEMA, preserve_index=False)
    silver_dir_str = str(SILVER_PATH)

    # 3. Delta Lake MERGE (Upsert) Operation
    if Path(silver_dir_str).exists() and (Path(silver_dir_str) / "_delta_log").exists():
        dt = DeltaTable(silver_dir_str)
        print("🔄 [Silver Layer] Existing Delta Table detected. Executing Delta MERGE (Upsert)...")
        (
            dt.merge(
                source=arrow_table,
                predicate="target.transaction_id = source.transaction_id",
                source_alias="source",
                target_alias="target"
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
    else:
        print("✨ [Silver Layer] Initializing new Silver Delta Table...")
        write_deltalake(silver_dir_str, arrow_table, mode="overwrite")

    dt_final = DeltaTable(silver_dir_str)
    print(f"✅ [Silver Layer] Delta Table updated | Version: {dt_final.version()} | Active Rows: {len(dt_final.to_pandas())}")

if __name__ == "__main__":
    run_silver_transformation()