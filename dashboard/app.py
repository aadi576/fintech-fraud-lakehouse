import sys
from pathlib import Path

# Add project root to Python search path
sys.path.append(str(Path(__file__).resolve().parent.parent))

from datetime import datetime, timezone
import streamlit as st
import pandas as pd
from deltalake import DeltaTable

from config.settings import SILVER_PATH, GOLD_PATH
from src.bronze_ingestion import ingest_to_bronze
from src.silver_transformation import run_silver_transformation
from src.gold_analytics import run_gold_analytics

# ------------------------------------------------------------------------------
# 1. PAGE SETUP
# ------------------------------------------------------------------------------
st.set_page_config(
    page_title="SENTINEL Global Risk Portal | Enterprise Lakehouse",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ------------------------------------------------------------------------------
# 2. MNC CORPORATE DESIGN SYSTEM (CSS)
# ------------------------------------------------------------------------------
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

    * {
        font-family: 'Plus Jakarta Sans', -apple-system, sans-serif !important;
    }

    .stApp {
        background: radial-gradient(circle at 10% 10%, #0d121f 0%, #070a10 100%);
        color: #e2e8f0;
    }

    /* Top Corporate Navigation Bar */
    .mnc-header {
        display: flex;
        align-items: center;
        justify-content: space-between;
        padding: 16px 24px;
        background: linear-gradient(135deg, rgba(22, 30, 46, 0.7) 0%, rgba(13, 18, 28, 0.9) 100%);
        border: 1px solid rgba(255, 255, 255, 0.08);
        border-radius: 16px;
        margin-bottom: 24px;
        backdrop-filter: blur(12px);
    }

    .mnc-brand-title {
        font-size: 24px;
        font-weight: 800;
        letter-spacing: -0.5px;
        background: linear-gradient(90deg, #FFFFFF 0%, #94A3B8 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
    }

    .mnc-system-status {
        display: flex;
        gap: 12px;
        align-items: center;
    }

    .mnc-pill {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        background: rgba(15, 23, 42, 0.8);
        border: 1px solid rgba(0, 229, 255, 0.3);
        color: #E2E8F0;
        padding: 5px 12px;
        border-radius: 9999px;
        font-size: 12px;
        font-weight: 600;
    }

    /* Pulsing Green Live Dot */
    .live-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background-color: #10B981;
        box-shadow: 0 0 10px #10B981;
        animation: pulseAnimation 2s infinite ease-in-out;
    }

    @keyframes pulseAnimation {
        0% { transform: scale(0.95); opacity: 0.7; }
        50% { transform: scale(1.2); opacity: 1; }
        100% { transform: scale(0.95); opacity: 0.7; }
    }

    /* Executive KPI Cards */
    .kpi-card {
        background: linear-gradient(135deg, rgba(22, 30, 46, 0.8) 0%, rgba(13, 18, 28, 0.9) 100%);
        border: 1px solid rgba(255, 255, 255, 0.08);
        border-radius: 16px;
        padding: 20px 22px;
        box-shadow: 0 10px 30px rgba(0, 0, 0, 0.35);
        transition: transform 0.2s ease, border-color 0.2s ease;
    }

    .kpi-card:hover {
        transform: translateY(-2px);
        border-color: rgba(0, 229, 255, 0.3);
    }

    .kpi-label {
        font-size: 12px;
        font-weight: 700;
        text-transform: uppercase;
        color: #94A3B8;
        letter-spacing: 0.8px;
        margin-bottom: 8px;
    }

    .kpi-val {
        font-size: 28px;
        font-weight: 800;
        color: #FFFFFF;
        letter-spacing: -0.5px;
    }

    .kpi-sub {
        font-size: 13px;
        color: #64748B;
        margin-top: 6px;
    }

    /* Sidebar Profile Card */
    .profile-card {
        padding: 16px;
        background: rgba(22, 30, 46, 0.6);
        border: 1px solid rgba(255, 255, 255, 0.08);
        border-radius: 12px;
        margin-top: 24px;
        margin-bottom: 16px;
    }

    /* Primary MNC Action Button */
    div.stButton > button:first-child {
        background: linear-gradient(135deg, #00C6FF 0%, #0072FF 100%) !important;
        color: #FFFFFF !important;
        border: none !important;
        border-radius: 12px !important;
        font-weight: 700 !important;
        padding: 12px 20px !important;
        width: 100%;
        box-shadow: 0 4px 18px rgba(0, 114, 255, 0.4) !important;
        transition: all 0.2s ease !important;
    }

    div.stButton > button:first-child:hover {
        transform: translateY(-2px) !important;
        box-shadow: 0 6px 24px rgba(0, 198, 255, 0.6) !important;
    }
</style>
""", unsafe_allow_html=True)

# ------------------------------------------------------------------------------
# 3. DATA & DELTA TABLES
# ------------------------------------------------------------------------------
try:
    dt_silver = DeltaTable(str(SILVER_PATH))
    dt_gold = DeltaTable(str(GOLD_PATH))
    silver_ver = dt_silver.version()
    gold_ver = dt_gold.version()
except Exception:
    silver_ver, gold_ver = "N/A", "N/A"

try:
    gold_df = DeltaTable(str(GOLD_PATH)).to_pandas()
except Exception:
    gold_df = pd.DataFrame()

# ------------------------------------------------------------------------------
# 4. MNC SIDEBAR NAVIGATION
# ------------------------------------------------------------------------------
with st.sidebar:
    st.markdown("""
    <div style="display: flex; align-items: center; gap: 10px; margin-bottom: 20px;">
        <span style="font-size: 28px;">🌐</span>
        <div>
            <div style="font-size: 16px; font-weight: 800; color: #FFFFFF;">SENTINEL GLOBAL</div>
            <div style="font-size: 11px; color: #94A3B8;">Enterprise Payment Security</div>
        </div>
    </div>
    """, unsafe_allow_html=True)

    app_mode = st.radio(
        "Navigation",
        ["📊 Executive Dashboard", "🚨 Live Fraud Operations", "🏛️ Architecture & Delta Specs"],
        label_visibility="collapsed"
    )

    st.markdown("---")
    st.markdown("#### ⚡ Pipeline Simulator")
    st.caption("Simulate real-time payment transactions and execute automated Medallion scoring.")

    if st.button("🚀 Ingest & Score Batch", type="primary"):
        with st.spinner("Executing Bronze ➔ Silver ➔ Gold in Delta Lake..."):
            ingest_to_bronze()
            run_silver_transformation()
            run_gold_analytics()
        st.success("✅ Payment batch processed!")
        st.rerun()

    # Engineer Profile Card
    st.markdown(f"""
    <div class="profile-card">
        <div style="display: flex; align-items: center; gap: 12px;">
            <div style="font-size: 24px;">👨‍💻</div>
            <div>
                <div style="font-size: 14px; font-weight: 700; color: #FFFFFF;">Aditya Kumar</div>
                <div style="font-size: 11px; color: #00E5FF; font-weight: 600;">Lead Data Engineer</div>
            </div>
        </div>
        <div style="font-size: 11px; color: #94A3B8; margin-top: 10px; border-top: 1px solid rgba(255,255,255,0.06); padding-top: 8px;">
            Cluster: <code>AWS us-east-1</code><br>
            Delta Log: <code>v{gold_ver} (Active)</code>
        </div>
    </div>
    """, unsafe_allow_html=True)

# ------------------------------------------------------------------------------
# 5. MNC INSTITUTIONAL HEADER
# ------------------------------------------------------------------------------
st.markdown(f"""
<div class="mnc-header">
    <div>
        <div class="mnc-brand-title">🛡️ SENTINEL &nbsp;|&nbsp; Enterprise FinTech Lakehouse</div>
        <div style="font-size: 13px; color: #94A3B8; margin-top: 3px;">
            Real-Time Transaction Telemetry, Delta Lake ACID Ledger & Anomaly Detection
        </div>
    </div>
    <div class="mnc-system-status">
        <div class="mnc-pill">
            <span class="live-dot"></span>
            <span>Gateway: <strong>99.99% Uptime</strong></span>
        </div>
        <div class="mnc-pill">
            <span>Delta Log: <strong>v{gold_ver}</strong></span>
        </div>
        <div class="mnc-pill">
            <span>Security: <strong>PCI-DSS Certified</strong></span>
        </div>
    </div>
</div>
""", unsafe_allow_html=True)

# ------------------------------------------------------------------------------
# 6. ROUTED PAGE CONTENT
# ------------------------------------------------------------------------------
if gold_df.empty:
    st.warning("⚠️ No Gold analytics data found yet. Run `python run_pipeline.py` or click 'Ingest & Score Batch' in the sidebar.")
else:
    total_volume = gold_df["amount_usd"].sum()
    fraud_df = gold_df[gold_df["fraud_risk_tier"] == "CRITICAL_FRAUD"]
    elevated_df = gold_df[gold_df["fraud_risk_tier"] == "ELEVATED_RISK"]
    total_txns = len(gold_df)
    fraud_count = len(fraud_df)
    fraud_rate_pct = round((fraud_count / total_txns) * 100, 1) if total_txns > 0 else 0.0

    # ==========================================================================
    # VIEW 1: EXECUTIVE DASHBOARD
    # ==========================================================================
    if app_mode == "📊 Executive Dashboard":
        # 4 Hero Metric Cards
        k1, k2, k3, k4 = st.columns(4)
        with k1:
            st.markdown(f"""
            <div class="kpi-card">
                <div class="kpi-label">Total Processed Volume</div>
                <div class="kpi-val">${total_volume:,.2f}</div>
                <div class="kpi-sub">Across {total_txns} total transactions</div>
            </div>
            """, unsafe_allow_html=True)

        with k2:
            st.markdown(f"""
            <div class="kpi-card" style="border-color: rgba(239, 68, 68, 0.3);">
                <div class="kpi-label" style="color: #F87171;">Critical Fraud Exposure</div>
                <div class="kpi-val" style="color: #F87171;">${fraud_df['amount_usd'].sum():,.2f}</div>
                <div class="kpi-sub">{fraud_count} flagged transactions</div>
            </div>
            """, unsafe_allow_html=True)

        with k3:
            st.markdown(f"""
            <div class="kpi-card" style="border-color: rgba(245, 158, 11, 0.3);">
                <div class="kpi-label" style="color: #FBBF24;">Elevated Risk Spend</div>
                <div class="kpi-val" style="color: #FBBF24;">${elevated_df['amount_usd'].sum():,.2f}</div>
                <div class="kpi-sub">{len(elevated_df)} suspicious velocity swipes</div>
            </div>
            """, unsafe_allow_html=True)

        with k4:
            st.markdown(f"""
            <div class="kpi-card">
                <div class="kpi-label">Incident Rate</div>
                <div class="kpi-val">{fraud_rate_pct}%</div>
                <div class="kpi-sub">Tolerance SLA &lt; 5.0%</div>
            </div>
            """, unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)

        # Visual Analytics
        c_left, c_right = st.columns([3, 2])
        with c_left:
            st.markdown("#### 💳 Volume Exposure by Merchant Category")
            merchant_agg = gold_df.groupby("merchant_name")["amount_usd"].sum().reset_index()
            st.bar_chart(merchant_agg, x="merchant_name", y="amount_usd", color="#00C6FF")

        with c_right:
            st.markdown("#### 🎯 Risk Tier Distribution")
            tier_counts = gold_df["fraud_risk_tier"].value_counts().reset_index()
            tier_counts.columns = ["Risk Tier", "Total Transactions"]
            st.dataframe(tier_counts, use_container_width=True, hide_index=True)

    # ==========================================================================
    # VIEW 2: LIVE FRAUD OPERATIONS
    # ==========================================================================
    elif app_mode == "🚨 Live Fraud Operations":
        st.markdown("### 🔍 Real-Time Transaction Investigation Console")
        st.caption("Inspect live payment ledger rows, analyze customer swipe frequencies, and export audit files.")

        f1, f2 = st.columns([1, 2])
        with f1:
            tier_filter = st.multiselect(
                "Filter by Partition Key (Risk Tier):",
                options=gold_df["fraud_risk_tier"].unique().tolist(),
                default=gold_df["fraud_risk_tier"].unique().tolist()
            )
        with f2:
            search_query = st.text_input("Search by Merchant Name or Masked Card:", "")

        view_df = gold_df[gold_df["fraud_risk_tier"].isin(tier_filter)]
        if search_query:
            view_df = view_df[
                view_df["merchant_name"].str.contains(search_query, case=False, na=False) |
                view_df["card_display"].str.contains(search_query, case=False, na=False)
            ]

        st.dataframe(
            view_df[[
                "transaction_id", "card_display", "merchant_name", "merchant_country",
                "amount_usd", "card_swipe_frequency", "total_card_spend_usd",
                "fraud_reason_flag", "fraud_risk_tier", "timestamp"
            ]],
            use_container_width=True,
            hide_index=True
        )

        csv_data = view_df.to_csv(index=False).encode('utf-8')
        st.download_button(
            label="📥 Export Investigation Audit Report (CSV)",
            data=csv_data,
            file_name=f"sentinel_fraud_audit_{int(datetime.now().timestamp())}.csv",
            mime="text/csv"
        )

    # ==========================================================================
    # VIEW 3: ARCHITECTURE & DELTA SPECS
    # ==========================================================================
    elif app_mode == "🏛️ Architecture & Delta Specs":
        st.markdown("### 🏛️ Medallion Architecture & Delta Lake ACID Specifications")
        
        st.markdown("""
        ```
        [API Gateway Stream]
              │
              ▼
        [BRONZE LAYER]  ──▶  Raw JSON Storage + Audit Envelopes (Batch ID, ISO Timestamps)
              │
              ▼
        [SILVER LAYER]  ──▶  Schema Enforcement + Delta Lake MERGE (Upsert) CDC
              │
              ▼
        [GOLD LAYER]    ──▶  SQL Window Functions + Partitioned Storage (fraud_risk_tier)
              │
              ▼
        [SENTINEL UI]   ──▶  Executive Fraud Command Center & Compliance Audit Export
        ```
        """)

        m1, m2, m3 = st.columns(3)
        m1.info(f"**Silver Delta Path:**\n`{SILVER_PATH}`")
        m2.info(f"**Gold Delta Path:**\n`{GOLD_PATH}`")
        m3.info(f"**Active Commits:**\n`{gold_ver + 1} JSON Delta Logs Recorded`")

st.markdown("<hr style='border-color: rgba(255,255,255,0.06); margin: 30px 0;'>", unsafe_allow_html=True)
st.caption("SENTINEL Global Platform | Engineered by Aditya Kumar | Production Data Lakehouse")