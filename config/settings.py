from pathlib import Path

# ==============================================================================
# 1. STORAGE PATHS (Medallion Lakehouse Directories)
# ==============================================================================
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

BRONZE_PATH = DATA_DIR / "bronze"
SILVER_PATH = DATA_DIR / "silver" / "transactions_delta"
GOLD_PATH = DATA_DIR / "gold" / "fraud_analytics_delta"

# Ensure directories exist on disk
for path in [BRONZE_PATH, SILVER_PATH.parent, GOLD_PATH.parent]:
    path.mkdir(parents=True, exist_ok=True)

# ==============================================================================
# 2. FINTECH FRAUD DETECTION RULES (Business Thresholds)
# ==============================================================================
# Rule 1: High-Value Transaction Threshold (Flag any single swipe over this amount)
HIGH_VALUE_THRESHOLD_USD = 5000.00

# Rule 2: Velocity Alert Window (Suspicious if card swiped 3+ times within 5 mins)
VELOCITY_WINDOW_MINUTES = 5
MAX_TRANSACTIONS_IN_WINDOW = 3

# Rule 3: High-Risk Merchant Category Codes (MCC)
# 7995: Betting/Gambling | 6051: Quasi-Cash/Crypto | 5944: Luxury Jewelry
HIGH_RISK_MCC_CODES = {"7995", "6051", "5944"}

# Rule 4: PII Masking Salt (Used to hash Card Numbers via SHA-256 for PCI-DSS compliance)
PII_HASH_SALT = "FINTECH_ENTERPRISE_SECURITY_2026"