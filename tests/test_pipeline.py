import sys
from pathlib import Path

# Add project root to Python search path
sys.path.append(str(Path(__file__).resolve().parent.parent))

import unittest
import pandas as pd
from deltalake import DeltaTable
from config.settings import SILVER_PATH, GOLD_PATH
from src.bronze_ingestion import mask_credit_card

class TestFinTechFraudLakehouse(unittest.TestCase):

    def test_pii_credit_card_masking(self):
        """Test 1: Verify credit cards are properly masked and hashed (PCI-DSS compliance)."""
        raw_card = "4532-1234-5678-9012"
        masked, token_hash = mask_credit_card(raw_card)

        # Must display only the last 4 digits
        self.assertEqual(masked, "****-****-****-9012")
        # Raw card number must NOT appear in the token
        self.assertNotIn("4532", token_hash)
        self.assertEqual(len(token_hash), 64)  # SHA-256 produces 64-char hex string

    def test_silver_deduplication_and_integrity(self):
        """Test 2: Verify Silver Delta table has zero duplicate transactions and valid amounts."""
        dt = DeltaTable(str(SILVER_PATH))
        df = dt.to_pandas()
        self.assertFalse(df.empty, "Silver Delta table is empty.")

        # Ensure zero duplicate transaction_ids
        duplicate_count = df.duplicated(subset=["transaction_id"]).sum()
        self.assertEqual(duplicate_count, 0, "Silver Delta table contains duplicate transactions!")

        # Ensure all transactions have positive amounts
        self.assertTrue((df["amount_usd"] > 0).all(), "Found invalid zero or negative transaction amounts!")

    def test_gold_fraud_scoring_logic(self):
        """Test 3: Verify high-value transactions (>=$5000) are flagged as CRITICAL."""
        dt = DeltaTable(str(GOLD_PATH))
        df = dt.to_pandas()
        self.assertFalse(df.empty, "Gold Delta table is empty.")

        # Any transaction >= $5,000 must be CRITICAL_FRAUD
        high_value_txns = df[df["amount_usd"] >= 5000.0]
        if not high_value_txns.empty:
            self.assertTrue(
                (high_value_txns["fraud_risk_tier"] == "CRITICAL_FRAUD").all(),
                "Found high-value transaction that was not flagged as CRITICAL_FRAUD!"
            )

if __name__ == "__main__":
    unittest.main()