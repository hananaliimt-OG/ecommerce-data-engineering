import pandas as pd
from pathlib import Path

RAW_DIR = Path("data/raw")
PROCESSED_DIR = Path("data/processed")

# Create processed directory if it doesn't exist
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

# Convert every CSV file to Parquet
for file_path in RAW_DIR.glob("*.csv"):

    dataset_name = file_path.stem

    df = pd.read_csv(file_path)

    output_path = PROCESSED_DIR / f"{dataset_name}.parquet"

    df.to_parquet(output_path, index=False)

    print(f"Converted: {dataset_name}")

print("\nAll datasets converted to Parquet successfully!")
