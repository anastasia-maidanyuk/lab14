from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, TimestampType
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

def save_to_silver():
    """
    Обробляє Bronze дані: видаляє дублікати, нормалізує та фільтрує
    """
    builder = SparkSession.builder \
        .appName("SpaceX_SaveToSilver") \
        .master("spark://spark:7077") \
        .config("spark.sql.warehouse.dir", "/opt/prefect/spark-warehouse") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    
    # Схема для Silver таблиці
    schema = StructType([
        StructField("launch_id", StringType()),
        StructField("launch_name", StringType()),
        StructField("launch_date", TimestampType()),
        StructField("launch_success", BooleanType()),
        StructField("fairings_reused", BooleanType()),
        StructField("fairings_recovery_attempt", BooleanType()),
        StructField("fairings_recovered", BooleanType()),
        StructField("rocket_id", StringType())
    ])
    
    table_name = "delta_silver"
    
    DeltaTable.createIfNotExists(spark) \
        .tableName(table_name) \
        .property("delta.enableChangeDataFeed", "true") \
        .addColumns(schema) \
        .execute()
    
    print("Читання з Bronze таблиці...")
    
    bronze_df = spark.readStream.format("delta") \
        .option("readChangeFeed", "true") \
        .load("/opt/prefect/spark-warehouse/delta_bronze")
    
    # Обробка даних
    silver_df = bronze_df.filter(col("_change_type") == "insert") \
        .filter(col("id").isNotNull()) \
        .filter(col("fairings").isNotNull()) \
        .withColumn("launch_id", col("id")) \
        .withColumn("launch_name", col("name")) \
        .withColumn("launch_date", col("date_utc").cast(TimestampType())) \
        .withColumn("launch_success", col("success")) \
        .withColumn("fairings_reused", col("fairings.reused")) \
        .withColumn("fairings_recovery_attempt", col("fairings.recovery_attempt")) \
        .withColumn("fairings_recovered", col("fairings.recovered")) \
        .withColumn("rocket_id", col("rocket")) \
        .select([
            "launch_id", "launch_name", "launch_date", "launch_success",
            "fairings_reused", "fairings_recovery_attempt", 
            "fairings_recovered", "rocket_id"
        ]) \
        .dropDuplicates(["launch_id"])
    
    print("Запис у Silver таблицю...")
    
    query = silver_df.writeStream.format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/checkpoints_silver") \
        .trigger(once=True) \
        .toTable(table_name)
    
    query.awaitTermination()
    print("Silver таблиця успішно оновлена")

if __name__ == "__main__":
    save_to_silver()