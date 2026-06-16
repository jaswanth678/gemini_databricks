from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def main():
    spark = SparkSession.builder.getOrCreate()
    
    # Create the cur schema if it doesn't exist
    spark.sql("CREATE SCHEMA IF NOT EXISTS codex_catalog.cur")
    
    print("Reading enriched table...")
    enriched_df = spark.table("codex_catalog.enr.bookings_enriched")
    
    print("Aggregating bookings by city...")
    # Group by city and count the number of bookings
    aggregated_df = enriched_df.groupBy("city").agg(
        F.count("booking_id").alias("booking_count")
    )
    
    target_table = "codex_catalog.cur.bookings_by_city"
    print(f"Writing to target table {target_table}...")
    
    # Overwrite the target table
    aggregated_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    
    print("Data successfully aggregated and stored.")

if __name__ == "__main__":
    main()