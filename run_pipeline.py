import time
from src.bronze_ingestion import ingest_to_bronze
from src.silver_transformation import run_silver_transformation
from src.gold_analytics import run_gold_analytics

def execute_lakehouse_pipeline():
    print("=" * 75)
    print("💳 INITIATING FINTECH REAL-TIME FRAUD DETECTION LAKEHOUSE (ETL)")
    print("=" * 75)
    
    start_total = time.time()

    # Step 1: Bronze Ingestion
    print("\n--- [STAGE 1/3] BRONZE LAYER: INGESTING FINANCIAL TRANSACTION STREAM ---")
    t0 = time.time()
    ingest_to_bronze()
    print(f"⏱️  Bronze stage completed in {round(time.time() - t0, 3)}s")

    # Step 2: Silver Cleansing & Delta Lake MERGE
    print("\n--- [STAGE 2/3] SILVER LAYER: SCHEMA ENFORCEMENT & DELTA MERGE (UPSERT) ---")
    t1 = time.time()
    run_silver_transformation()
    print(f"⏱️  Silver stage completed in {round(time.time() - t1, 3)}s")

    # Step 3: Gold Fraud Scoring & Partitioning
    print("\n--- [STAGE 3/3] GOLD LAYER: DISTRIBUTED FRAUD SCORING & PARTITIONING ---")
    t2 = time.time()
    run_gold_analytics()
    print(f"⏱️  Gold stage completed in {round(time.time() - t2, 3)}s")

    total_duration = round(time.time() - start_total, 3)
    print("\n" + "=" * 75)
    print(f"✅ FINTECH LAKEHOUSE PIPELINE RUN FINISHED IN {total_duration}s")
    print("=" * 75)

if __name__ == "__main__":
    execute_lakehouse_pipeline()