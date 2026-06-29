import json
import urllib.request
from datetime import datetime
import snowflake.connector


def extract_crypto_prices():
    url = (
        "https://api.coingecko.com/api/v3/coins/markets"
        "?vs_currency=usd"
        "&ids=bitcoin,ethereum,solana"
        "&order=market_cap_desc"
        "&per_page=3"
        "&page=1"
        "&sparkline=false"
    )

    with urllib.request.urlopen(url) as response:
        data = json.loads(response.read().decode())

    records = []

    for coin in data:
        records.append({
            "coin_id": coin["id"],
            "symbol": coin["symbol"],
            "name": coin["name"],
            "current_price": coin["current_price"],
            "market_cap": coin["market_cap"],
            "total_volume": coin["total_volume"],
            "price_change_percentage_24h": coin["price_change_percentage_24h"],
            "extracted_at": datetime.utcnow().isoformat()
        })

    output_path = "/usr/local/airflow/include/crypto_prices.json"

    with open(output_path, "w") as file:
        json.dump(records, file, indent=4)

    print("Extracted crypto data:")
    print(json.dumps(records, indent=4))


def load_crypto_prices_to_snowflake():
    input_path = "/usr/local/airflow/include/crypto_prices.json"

    with open(input_path, "r") as file:
        records = json.load(file)

    conn = snowflake.connector.connect(
        user="jaideepg",
        password="YOUR_PASSWORD",
        account="ud14034.ca-central-1.aws",
        warehouse="COMPUTE_WH",
        database="CRYPTO_DB",
        schema="RAW",
        role="ACCOUNTADMIN"
    )

    cursor = conn.cursor()

    insert_sql = """
        INSERT INTO RAW_CRYPTO_PRICES (
            coin_id,
            symbol,
            name,
            current_price,
            market_cap,
            total_volume,
            price_change_percentage_24h,
            extracted_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """

    for row in records:
        cursor.execute(insert_sql, (
            row["coin_id"],
            row["symbol"],
            row["name"],
            row["current_price"],
            row["market_cap"],
            row["total_volume"],
            row["price_change_percentage_24h"],
            row["extracted_at"]
        ))

    conn.commit()
    cursor.close()
    conn.close()

    print(f"Loaded {len(records)} records into Snowflake.")