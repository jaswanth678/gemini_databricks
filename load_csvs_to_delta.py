import pandas as pd
from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder.getOrCreate()
    
    datasets = {
        "airports": "https://raw.githubusercontent.com/anshlambagit/Claude_X_Dtabricks/refs/heads/main/airports.csv",
        "bookings": "https://raw.githubusercontent.com/anshlambagit/Claude_X_Dtabricks/refs/heads/main/bookings.csv",
        "passengers": "https://raw.githubusercontent.com/anshlambagit/Claude_X_Dtabricks/refs/heads/main/passengers.csv"
    }

    catalog = "codex_catalog"
    schema = "raw"

    for table_name, url in datasets.items():
        print(f"Fetching {table_name} from {url}...")
        pdf = pd.read_csv(url)
        
        print(f"Converting to Spark DataFrame...")
        df = spark.createDataFrame(pdf)
        
        full_table_name = f"{catalog}.{schema}.{table_name}"
        print(f"Writing to Delta table {full_table_name}...")
        
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_table_name)
        print(f"Successfully loaded {table_name}.")

    print("All datasets loaded successfully.")

if __name__ == "__main__":
    main()