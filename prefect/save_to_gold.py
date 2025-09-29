from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, avg, when, year, month
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

def save_to_gold():
    """
    Виконує агрегацію для аналізу успішності відновлення та повторного використання обтічників
    """
    builder = SparkSession.builder \
        .appName("SpaceX_SaveToGold") \
        .master("spark://spark:7077") \
        .config("spark.sql.warehouse.dir", "/opt/prefect/spark-warehouse") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    
    print("Читання з Silver таблиці...")
    
    silver_df = spark.readStream.format("delta") \
        .option("readChangeFeed", "true") \
        .load("/opt/prefect/spark-warehouse/delta_silver")
    
    # Агрегація даних
    gold_df = silver_df.filter(col("_change_type") == "insert") \
        .withColumn("launch_year", year("launch_date")) \
        .withColumn("launch_month", month("launch_date")) \
        .groupBy("launch_year", "launch_month") \
        .agg(
            count("*").alias("total_launches"),
            _sum(when(col("fairings_reused") == True, 1).otherwise(0)).alias("fairings_reused_count"),
            _sum(when(col("fairings_recovery_attempt") == True, 1).otherwise(0)).alias("recovery_attempts_count"),
            _sum(when(col("fairings_recovered") == True, 1).otherwise(0)).alias("successful_recoveries_count"),
            _sum(when(col("launch_success") == True, 1).otherwise(0)).alias("successful_launches_count")
        ) \
        .withColumn(
            "recovery_success_rate",
            when(col("recovery_attempts_count") > 0, 
                 (col("successful_recoveries_count") / col("recovery_attempts_count")) * 100
            ).otherwise(0)
        ) \
        .withColumn(
            "reuse_rate",
            when(col("total_launches") > 0,
                 (col("fairings_reused_count") / col("total_launches")) * 100
            ).otherwise(0)
        )
    
    print("Запис у Gold таблицю...")
    
    query = gold_df.writeStream.format("delta") \
        .outputMode("complete") \
        .option("checkpointLocation", "/tmp/checkpoints_gold") \
        .trigger(once=True) \
        .toTable("delta_gold")
    
    query.awaitTermination()
    
    print("Збереження результатів у CSV...")
    
    # Збереження у CSV для Tableau
    gold_table = spark.read.format("delta").table("delta_gold")
    gold_table = gold_table.orderBy("launch_year", "launch_month")
    
    # Конвертація у Pandas та збереження
    gold_table.toPandas().to_csv(
        '/opt/prefect/spark-warehouse/result/spacex_fairings_analysis.csv',
        index=False
    )
    
    print("Gold таблиця та CSV успішно створені")
    print(f"Всього агрегованих записів: {gold_table.count()}")

if __name__ == "__main__":
    save_to_gold()