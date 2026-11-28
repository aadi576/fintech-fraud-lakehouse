import sys
from pathlib import Path

# Add project root to Python search path
sys.path.append(str(Path(__file__).resolve().parent.parent))
from datetime import datetime, timezone, timedelta
import random

import hashlib
import json
import uuid
...


from config.settings import BRONZE_PATH, PII_HASH_SALT

def mask_credit_card(card_number: str) -> tuple[str, str]:
    """
    PCI-DSS Compliance:
    1. Returns a masked display string (e.g., ****-****-****-4321)
    2. Returns a deterministic SHA-256 cryptographic token for tracking
    """
    clean_card = card_number.replace("-", "").strip()
    last_four = clean_card[-4:]
    masked_display = f"****-****-****-{last_four}"
    
    # Hash the card with security salt
    token_hash = hashlib.sha256(f"{clean_card}_{PII_HASH_SALT}".encode()).hexdigest()
    return masked_display, token_hash

def generate_financial_stream(num_records: int = 15) -> list[dict]:
    """Generates realistic transaction payloads containing both normal and fraudulent events."""
    merchants = [
        {"name": "Whole Foods Market", "mcc": "5411", "country": "US"},
        {"name": "Apple Store Fifth Ave", "mcc": "5732", "country": "US"},
        {"name": "Starbucks Coffee", "mcc": "5814", "country": "US"},
        {"name": "Monte Carlo Casino", "mcc": "7995", "country": "MC"},  # High-risk gambling
        {"name": "Binance Global Crypto", "mcc": "6051", "country": "KY"}, # High-risk quasi-cash
        {"name": "Dubai Luxury Gold & Diamonds", "mcc": "5944", "country": "AE"}, # High-value luxury
    ]

    base_cards = [
        "4532-8765-1092-4819", # Normal Card A
        "5421-9988-3344-7712", # Normal Card B
        "4111-1111-1111-9999", # Suspicious Card (Velocity Attack)
        "3782-8224-6310-0055", # High Roller Card
    ]

    records = []
    now = datetime.now(timezone.utc)

    for i in range(num_records):
        txn_id = f"TXN_{uuid.uuid4().hex[:10].upper()}"
        card_raw = random.choice(base_cards)
        masked_card, card_token = mask_credit_card(card_raw)
        merchant = random.choice(merchants)
        
        # Inject Fraud Patterns
        if card_raw.endswith("9999"):
            # Pattern A: Velocity Burst (Same card swiped multiple times in 1 minute)
            txn_time = now - timedelta(seconds=random.randint(10, 60))
            amount = round(random.uniform(150.0, 480.0), 2)
        elif merchant["mcc"] in ["5944", "7995"] and card_raw.endswith("0055"):
            # Pattern B: High-Value Anomaly ($6,000 - $12,000)
            txn_time = now - timedelta(minutes=random.randint(2, 10))
            amount = round(random.uniform(6000.0, 12500.0), 2)
        else:
            # Normal Daily Spend ($5 - $350)
            txn_time = now - timedelta(minutes=random.randint(5, 60))
            amount = round(random.uniform(5.50, 350.0), 2)

        records.append({
            "transaction_id": txn_id,
            "card_display": masked_card,
            "card_token_hash": card_token,
            "merchant_name": merchant["name"],
            "merchant_mcc": merchant["mcc"],
            "merchant_country": merchant["country"],
            "amount_usd": amount,
            "currency": "USD",
            "timestamp": txn_time.isoformat(),
            "status": "SETTLED" if amount < 5000 else "PENDING_REVIEW"
        })

    return records

def ingest_to_bronze() -> str:
    """Ingests raw payloads with an immutable audit envelope into the Bronze layer."""
    batch_id = str(uuid.uuid4())[:8]
    ingested_at = datetime.now(timezone.utc).isoformat()
    raw_data = generate_financial_stream()

    envelope = {
        "audit_metadata": {
            "batch_id": batch_id,
            "ingested_at": ingested_at,
            "producer": "Stripe_Global_Payment_Gateway_v2",
            "record_count": len(raw_data),
            "compliance_checked": True
        },
        "payload": raw_data
    }

    file_name = f"raw_transactions_batch_{batch_id}_{int(datetime.now().timestamp())}.json"
    file_path = BRONZE_PATH / file_name

    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(envelope, f, indent=2)

    print(f"📦 [Bronze Layer] Ingested {len(raw_data)} transactions into: {file_path.name}")
    return str(file_path)

if __name__ == "__main__":
    ingest_to_bronze()