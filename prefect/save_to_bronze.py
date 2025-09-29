from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, ArrayType
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

def save_to_bronze():
    """
    Читає дані з Kafka та зберігає їх у Bronze таблицю (сирі дані)
    """
    # Ініціалізація SparkSession
    builder = SparkSession.builder \
        .appName("SpaceX_SaveToBronze") \
        .master("spark://spark:7077") \
        .config("spark.sql.warehouse.dir", "/opt/prefect/spark-warehouse") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    
    packages = ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"]
    spark = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
    
    # Схема для вкладених даних про fairings
    fairings_schema = StructType([
        StructField("reused", BooleanType()),
        StructField("recovery_attempt", BooleanType()),
        StructField("recovered", BooleanType()),
        StructField("ships", ArrayType(StringType()))
    ])
    
    # Основна схема даних
    schema = StructType([
        StructField("id", StringType()),
        StructField("name", StringType()),
        StructField("date_utc", StringType()),
        StructField("date_local", StringType()),
        StructField("success", BooleanType()),
        StructField("fairings", fairings_schema),
        StructField("rocket", StringType()),
        StructField("launchpad", StringType()),
        StructField("details", StringType())
    ])
    
    table_name = "delta_bronze"
    
    # Створення таблиці, якщо не існує
    DeltaTable.createIfNotExists(spark) \
        .tableName(table_name) \
        .property("delta.enableChangeDataFeed", "true") \
        .addColumns(schema) \
        .execute()
    
    print("Читання даних з Kafka...")
    
    # Читання з Kafka
    df = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "spacex-launches-topic") \
        .option("startingOffsets", "earliest") \
        .load()
    
    # Парсинг JSON
    df = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")
    
    print("Запис у Bronze таблицю...")
    
    # Запис у Delta таблицю (Bronze)
    query = df.writeStream.format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/checkpoints_bronze") \
        .trigger(once=True) \
        .toTable(table_name)
    
    query.awaitTermination()
    print("Bronze таблиця успішно оновлена")

if __name__ == "__main__":
    save_to_bronze()