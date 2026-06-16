from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder.getOrCreate()
    
    # The enr schema exists, but checking just in case
    spark.sql("CREATE SCHEMA IF NOT EXISTS codex_catalog.enr")
    
    print("Reading raw tables...")
    bookings = spark.table("codex_catalog.raw.bookings")
    passengers = spark.table("codex_catalog.raw.passengers")
    airports = spark.table("codex_catalog.raw.airports")
    
    print("Joining tables...")
    # Join on passenger_id and airport_id
    enriched = bookings.join(passengers, on="passenger_id", how="left") \
                       .join(airports, on="airport_id", how="left")
    
    target_table = "codex_catalog.enr.bookings_enriched"
    print(f"Writing to target table {target_table}...")
    
    # Overwrite the target table completely
    enriched.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    
    print("Data successfully enriched and stored.")

if __name__ == "__main__":
    main()