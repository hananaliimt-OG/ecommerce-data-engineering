import pandas as pd
from pathlib import Path

# Define the project data directory
DATA_DIR = Path("data/raw")

# Define the orders dataset
ORDERS_FILE = DATA_DIR / "olist_orders_dataset.csv"

# Read the orders dataset
orders = pd.read_csv(ORDERS_FILE)

print("Orders dataset loaded successfully!")
print("Total records:", len(orders))
print("Total columns:", len(orders.columns))
