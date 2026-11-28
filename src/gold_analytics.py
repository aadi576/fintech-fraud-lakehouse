import sys
from pathlib import Path

# Add project root to Python search path
sys.path.append(str(Path(__file__).resolve().parent.parent))

from datetime import datetime, timezone
import duckdb
import pandas as pd
from deltalake import DeltaTable, write_deltalake

from config.settings import SILVER_PATH, GOLD_PATH, HIGH_VALUE_THRESHOLD_USD, HIGH_RISK_MCC_CODES

def run_gold_analytics() -> None:
    """Reads Silver Delta table, executes distributed SQL fraud scoring, and writes partitioned Gold Delta table."""
    silver_dir_str = str(SILVER_PATH)
    gold_dir_str = str(GOLD_PATH)

    try:
        dt_silver = DeltaTable(silver_dir_str)
    except Exception as e:
        print(f"⚠️ [Gold Layer] Could not read Silver Delta Table: {e}")
        return

    silver_df = dt_silver.to_pandas()
    if silver_df.empty:
        print("⚠️ [Gold Layer] Silver Delta Table is empty.")
        return

    # Use DuckDB for high-speed analytical SQL with Window Functions
    con = duckdb.connect()
    con.register("silver_txns", silver_df)

    # Convert Python set of MCC codes into SQL tuple string: "('7995', '6051', '5944')"
    mcc_list_sql = ", ".join(f"'{m}'" for m in HIGH_RISK_MCC_CODES)

    sql_query = f"""
    WITH card_velocity AS (
        SELECT 
            transaction_id,
            card_display,
            card_token_hash,
            merchant_name,
            merchant_mcc,
            merchant_country,
            amount_usd,
            timestamp,
            status,
            -- Window Function: Count how many times this card was swiped in this batch
            COUNT(*) OVER(PARTITION BY card_token_hash) AS card_swipe_frequency,
            -- Window Function: Calculate total spend across all swipes for this card
            ROUND(SUM(amount_usd) OVER(PARTITION BY card_token_hash), 2) AS total_card_spend_usd
        FROM silver_txns
    ),
    fraud_scoring AS (
        SELECT 
            *,
            -- Fraud Rule Engine
            CASE 
                WHEN amount_usd >= {HIGH_VALUE_THRESHOLD_USD} THEN 'CRITICAL_HIGH_VALUE'
                WHEN merchant_mcc IN ({mcc_list_sql}) AND amount_usd >= 1000 THEN 'CRITICAL_HIGH_RISK_MCC'
                WHEN card_swipe_frequency >= 3 THEN 'ELEVATED_VELOCITY_BURST'
                WHEN merchant_country != 'US' AND amount_usd >= 1500 THEN 'ELEVATED_CROSS_BORDER'
                ELSE 'NORMAL_ACTIVITY'
            END AS fraud_reason_flag,
            CASE 
                WHEN amount_usd >= {HIGH_VALUE_THRESHOLD_USD} OR merchant_mcc IN ({mcc_list_sql}) THEN 'CRITICAL_FRAUD'
                WHEN card_swipe_frequency >= 3 OR merchant_country != 'US' THEN 'ELEVATED_RISK'
                ELSE 'LOW_RISK'
            END AS fraud_risk_tier
        FROM card_velocity
    )
    SELECT 
        transaction_id,
        card_display,
        merchant_name,
        merchant_mcc,
        merchant_country,
        amount_usd,
        card_swipe_frequency,
        total_card_spend_usd,
        fraud_reason_flag,
        fraud_risk_tier,
        timestamp,
        CURRENT_TIMESTAMP AS gold_scored_at
    FROM fraud_scoring
    ORDER BY amount_usd DESC;
    """

    gold_df = con.execute(sql_query).df()
    print(f"📊 [Gold Layer] Scored {len(gold_df)} transactions across {gold_df['fraud_risk_tier'].nunique()} risk tiers.")

    # Write to Gold Delta Table partitioned by fraud_risk_tier
    write_deltalake(
        gold_dir_str,
        gold_df,
        mode="overwrite",
        partition_by=["fraud_risk_tier"]
    )

    dt_gold = DeltaTable(gold_dir_str)
    print(f"✅ [Gold Layer] Gold Delta Table updated | Version: {dt_gold.version()} | Partitioned by: fraud_risk_tier")

if __name__ == "__main__":
    run_gold_analytics()