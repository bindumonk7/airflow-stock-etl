from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd


def extract_stock_data():
    import requests
    import pandas as pd

    API_KEY = "HMCFH46ZMIAACXJY"
    SYMBOL = "AAPL"

    url = (
        "https://www.alphavantage.co/query?"
        f"function=TIME_SERIES_DAILY&symbol={SYMBOL}&apikey={API_KEY}"
    )

    response = requests.get(url)
    data = response.json()

    # Get daily stock data
    daily_data = data["Time Series (Daily)"]

    # Convert JSON to DataFrame
    df = pd.DataFrame.from_dict(daily_data, orient="index")

    # Reset index to get date as column
    df.reset_index(inplace=True)
    df.rename(columns={"index": "date"}, inplace=True)

    # Save proper CSV
    df.to_csv("stock_data.csv", index=False)



def transform_stock_data():
    import pandas as pd

    # Read extracted CSV
    df = pd.read_csv("stock_data.csv")

    # Normalize column names
    df.columns = df.columns.str.strip().str.lower()

    # FIX: rename Alpha Vantage close column
    df.rename(columns={"4. close": "close"}, inplace=True)

    print("Columns after normalization:", df.columns.tolist())

    # Ensure close column exists
    if "close" not in df.columns:
        raise ValueError(f"'close' column not found. Available columns: {df.columns.tolist()}")

    # Convert close to numeric
    df["close"] = pd.to_numeric(df["close"], errors="coerce")

    # Calculate SMAs
    df["sma_10"] = df["close"].rolling(window=10).mean()
    df["sma_20"] = df["close"].rolling(window=20).mean()

    df.to_csv("stock_data_transformed.csv", index=False)


def load_stock_data():
    print("Load step completed")


with DAG(
    dag_id="stock_etl_dag",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract_stock_data",
        python_callable=extract_stock_data,
    )

    transform_task = PythonOperator(
        task_id="transform_stock_data",
        python_callable=transform_stock_data,
    )

    load_task = PythonOperator(
        task_id="load_stock_data",
        python_callable=load_stock_data,
    )

    extract_task >> transform_task >> load_task
