import pandas as pd
from pathlib import Path

DATA_DIR = Path("data/raw")

# Load all CSV files
datasets = {}

for file_path in DATA_DIR.glob("*.csv"):
    dataset_name = file_path.stem

    datasets[dataset_name] = pd.read_csv(file_path)

    print(f"Loaded: {dataset_name}")
    print(f"Records: {len(datasets[dataset_name])}")
    print("-" * 40)

print("\nAll datasets loaded successfully!")
print("Total datasets:", len(datasets))
