import sys
import os
from datetime import datetime, timedelta

# Add plugins to path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../plugins')))

from etl.extract import extract_crypto_data
from etl.transform import transform_crypto_data
from etl.load import load_to_database

def backfill(days: int = 7):
    print(f"Starting backfill for the last {days} days...")
    
    # Use a fixed DB URL for local execution
    db_url = "sqlite:///data/crypto.db"
    
    # Ensure data directory exists
    if not os.path.exists("data"):
        os.makedirs("data")

    for i in range(days, -1, -1):
        date = (datetime.now() - timedelta(days=i)).strftime('%Y-%m-%d')
        print(f"\nProcessing date: {date}")
        
        try:
            # Extract
            print("  Extracting...")
            raw_data = extract_crypto_data(coins=50, execution_date=date)
            
            # Transform
            print("  Transforming...")
            clean_df = transform_crypto_data(raw_data, date)
            records = clean_df.to_dict(orient="records")
            
            # Load
            print("  Loading...")
            rows = load_to_database(records, date, db_url=db_url)
            print(f"  [OK] Successfully loaded {rows} rows for {date}")
            
        except Exception as e:
            print(f"  [ERROR] On {date}: {e}")

if __name__ == "__main__":
    backfill(7)
