import pandas as pd
import numpy as np
%pip install faker
from faker import Faker
import random
from datetime import datetime, timedelta
import os

fake = Faker()
random.seed(42)
np.random.seed(42)

OUT = "https://dbc-ca3f5d62-c8c0.cloud.databricks.com/browse/folders/1768195859529091?o=7474660267581352"
##https://dbc-ca3f5d62-c8c0.cloud.databricks.com/browse/folders/1768195859529091?o=7474660267581352
# https://dbc-ca3f5d62-c8c0.cloud.databricks.com/browse/folders/1768195859529089?o=7474660267581352\
os.makedirs(OUT, exist_ok=True)
# ---------------- Branches ----------------
branches = []
cities = ["Cairo", "Alexandria", "Giza", "Dubai", "Riyadh", "Doha", "Amman", "London", "New York"]
for i in range(1, 21):
    branches.append({
        "branch_id": f"BR{i:03d}",
        "branch_name": f"{random.choice(cities)} Branch {i}",
        "city": random.choice(cities),
        "country": random.choice(["EG", "AE", "SA", "QA", "JO", "UK", "US"]),
        "region": random.choice(["MENA", "EU", "NA"])
    })
df_branches = pd.DataFrame(branches)
df_branches.to_csv(f"{OUT}/branches.csv", index=False)

# ---------------- Customers ----------------
segments = ["Retail", "Premium", "Corporate", "SME"]
customers = []
for i in range(1, 2001):
    customers.append({
        "customer_id": f"CUST{i:05d}",
        "full_name": fake.name(),
        "email": fake.email(),
        "phone": fake.phone_number(),
        "dob": fake.date_of_birth(minimum_age=18, maximum_age=80).isoformat(),
        "nationality": random.choice(["EG", "AE", "SA", "QA", "JO", "UK", "US", "FR"]),
        "segment": random.choice(segments),
        "kyc_status": random.choice(["Verified", "Pending", "Rejected"]),
        "signup_date": fake.date_between(start_date="-5y", end_date="-30d").isoformat(),
        "branch_id": random.choice(df_branches["branch_id"].tolist())
    })
df_customers = pd.DataFrame(customers)
df_customers.to_csv(f"{OUT}/customers.csv", index=False)

# ---------------- Accounts ----------------
account_types = ["Savings", "Checking", "Credit Card", "Loan", "FX"]
currencies = ["USD", "EUR", "EGP", "AED", "SAR"]
accounts = []
acc_counter = 1
for cust in customers:
    n_acc = random.randint(1, 3)
    for _ in range(n_acc):
        accounts.append({
            "account_id": f"ACC{acc_counter:06d}",
            "customer_id": cust["customer_id"],
            "account_type": random.choice(account_types),
            "currency": random.choice(currencies),
            "open_date": fake.date_between(start_date="-5y", end_date="-1d").isoformat(),
            "status": random.choices(["Active", "Closed", "Frozen"], weights=[85, 10, 5])[0],
            "credit_limit": round(random.choice([0, 0, 5000, 10000, 20000, 50000]), 2)
        })
        acc_counter += 1
df_accounts = pd.DataFrame(accounts)
df_accounts.to_csv(f"{OUT}/accounts.csv", index=False)

# ---------------- FX Rates ----------------
fx_rates = []
base_rates = {"USD": 1.0, "EUR": 1.08, "EGP": 0.0205, "AED": 0.2723, "SAR": 0.2667}
start = datetime(2024, 1, 1)
for d in range(365):
    date = start + timedelta(days=d)
    for ccy, rate in base_rates.items():
        fluctuation = rate * random.uniform(-0.01, 0.01)
        fx_rates.append({
            "date": date.date().isoformat(),
            "currency": ccy,
            "rate_to_usd": round(rate + fluctuation, 6)
        })
df_fx = pd.DataFrame(fx_rates)
df_fx.to_csv(f"{OUT}/fx_rates.csv", index=False)

# ---------------- Transactions ----------------
txn_types = ["Deposit", "Withdrawal", "Transfer", "Payment", "Card Purchase", "ATM Withdrawal"]
merchant_categories = ["Groceries", "Electronics", "Travel", "Dining", "Utilities", "Healthcare", "Entertainment", "Online Shopping"]
channels = ["Mobile App", "Web", "ATM", "Branch", "POS"]

transactions = []
txn_id = 1
account_ids = df_accounts["account_id"].tolist()
account_currency_map = dict(zip(df_accounts["account_id"], df_accounts["currency"]))

for d in range(180):
    date = (datetime(2025, 1, 1) + timedelta(days=d))
    n_txns = random.randint(800, 1200)
    for _ in range(n_txns):
        acc = random.choice(account_ids)
        ttype = random.choice(txn_types)
        amount = round(np.random.exponential(scale=200) + 5, 2)

        # Inject fraud-like patterns ~0.5%
        is_fraud = 0
        if random.random() < 0.005:
            is_fraud = 1
            amount = round(amount * random.uniform(5, 20), 2)

        ts = date + timedelta(hours=random.randint(0,23), minutes=random.randint(0,59))

        transactions.append({
            "transaction_id": f"TXN{txn_id:08d}",
            "account_id": acc,
            "transaction_date": ts.isoformat(),
            "transaction_type": ttype,
            "amount": amount,
            "currency": account_currency_map[acc],
            "merchant_category": random.choice(merchant_categories) if ttype in ["Card Purchase","Payment"] else None,
            "channel": random.choice(channels),
            "is_fraud_flag": is_fraud
        })
        txn_id += 1

df_txn = pd.DataFrame(transactions)
df_txn.to_csv(f"{OUT}/transactions.csv", index=False)

print("Generated files:")
for f in ["branches.csv","customers.csv","accounts.csv","fx_rates.csv","transactions.csv"]:
    df = pd.read_csv(f"{OUT}/{f}")
    print(f"  {f}: {len(df)} rows")
