import pandas as pd
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. EXTRACT: Підключаємося до PostgreSQL та забираємо дані з нашого View через Pandas
conn = psycopg2.connect(
    host="localhost",
    database="postgres",
    user="oleksandrsolonenko",
    port="5432"
)
pandas_df = pd.read_sql("SELECT * FROM v_active_sales_pipeline", conn)
conn.close()

# 2. Ініціалізуємо SparkSession та передаємо дані з Pandas у розподілений Spark DataFrame
spark = SparkSession.builder.appName("EndToEndPipeline").getOrCreate()
spark_df = spark.createDataFrame(pandas_df)

spark_df = spark_df.na.fill(value=0, subset=["amount"])

spark_df = spark_df.withColumn("amount_EUR", spark_df["amount"] * 0.90)

spark_df = spark_df.withColumn("client_tier", F.when(spark_df["customer_total_spent"] >= 300, "VIP").otherwise("Standard"))

# Показуємо проміжний результат роботи Spark у терміналі
spark_df.show()

# 4. LOAD: Конвертуємо фінальний Spark DataFrame назад у Pandas і зберігаємо в Excel
final_pandas_df = spark_df.toPandas()
final_pandas_df.to_excel("global_audit_report.xlsx", index=False)
print("Pipeline successfully finished!")
