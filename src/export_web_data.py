import sys
from pathlib import Path

# Add project root to path
sys.path.append(str(Path(__file__).resolve().parent.parent))

import json
from deltalake import DeltaTable
from config.settings import GOLD_PATH, SILVER_PATH

def export_gold_to_json():
    """Exports Gold Delta Table into JSON and JS for the Enterprise Web Portal."""
    gold_dir = str(GOLD_PATH)
    silver_dir = str(SILVER_PATH)

    try:
        dt_gold = DeltaTable(gold_dir)
        df_gold = dt_gold.to_pandas()
        gold_version = dt_gold.version()
    except Exception as e:
        print(f"Could not read Gold Delta: {e}")
        return

    try:
        dt_silver = DeltaTable(silver_dir)
        silver_version = dt_silver.version()
    except Exception:
        silver_version = 0

    records = df_gold.to_dict(orient="records")

    total_volume = float(df_gold["amount_usd"].sum())
    fraud_df = df_gold[df_gold["fraud_risk_tier"] == "CRITICAL_FRAUD"]
    elevated_df = df_gold[df_gold["fraud_risk_tier"] == "ELEVATED_RISK"]
    low_df = df_gold[df_gold["fraud_risk_tier"] == "LOW_RISK"]

    summary = {
        "metadata": {
            "gold_version": gold_version,
            "silver_version": silver_version,
            "cluster_region": "AWS us-east-1 (N. Virginia)",
            "pci_compliance": "Level-1 Certified",
            "sla_uptime": "99.99%",
            "last_synced": str(df_gold["timestamp"].max() if not df_gold.empty else "")
        },
        "kpis": {
            "total_volume": round(total_volume, 2),
            "total_count": len(df_gold),
            "fraud_volume": round(float(fraud_df["amount_usd"].sum()), 2),
            "fraud_count": len(fraud_df),
            "elevated_volume": round(float(elevated_df["amount_usd"].sum()), 2),
            "elevated_count": len(elevated_df),
            "low_count": len(low_df),
            "incident_rate": round((len(fraud_df) / len(df_gold) * 100) if len(df_gold) > 0 else 0, 1)
        },
        "transactions": records
    }

    dash_dir = Path(__file__).resolve().parent.parent / "dashboard"
    
    # 1. Write JSON
    json_path = dash_dir / "data.json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, default=str)

    # 2. Write data.js (Bypasses Browser file:// CORS restrictions!)
    js_path = dash_dir / "data.js"
    with open(js_path, "w", encoding="utf-8") as f:
        f.write("window.SENTINEL_DATA = " + json.dumps(summary, indent=2, default=str) + ";\n")

    print(f"✅ Successfully exported {len(records)} Delta records to data.js & data.json")

if __name__ == "__main__":
    export_gold_to_json()
