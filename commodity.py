
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col, regexp_replace, trim, regexp_extract, count, lit, size
import findspark

findspark.init()

spark = SparkSession.builder.appName("supplychain_etl").getOrCreate()

path = r"C:\Users\vijay\OneDrive\Desktop\Work Docs\AWS_docs\Dataset\Supply_chain_1.xls"

# Read Excel with pandas
pdf = pd.read_excel(path, sheet_name= "2010_Detail_Commodity")

# Convert pandas DataFrame → Spark DataFrame
df = spark.createDataFrame(pdf)

df = df.withColumn("items", split(col("Commodity Name"), ','))

df = df.withColumn("item1", col("items").getItem(0)) \
       .withColumn("item2", col("items").getItem(1)) \
       .withColumn("item3", col("items").getItem(2)) \
       .withColumn("item4", col("items").getItem(3))\
       .withColumn("item5", col("items").getItem(4)) \
       .withColumn("item6", col("items").getItem(5)) \
       .withColumn("item7", col("items").getItem(6))\
       .withColumn("product_count", size(split(regexp_replace("Commodity Name", " and", ","), ",")))


dropped_df = df.drop("Commodity Name", "items")\
       .fillna("Not Available")

items_df = dropped_df.withColumn("item3", trim(regexp_replace(col("item3"), "and", "")))\
       .withColumn("item4", trim(regexp_replace(col("item4"), "and", "")))\
       .withColumn("item2", trim(col("item2")))\
       .withColumn("item5", trim(col("item5")))\
       .withColumn("item6", trim(col("item6")))\
       .withColumn("item7", trim(col("item7")))\
       .withColumnRenamed("Commodity Code", "commodity_code")\
       .withColumnRenamed("item1", "product_1")\
       .withColumnRenamed("item2", "product_2")\
       .withColumnRenamed("item3", "product_3")\
       .withColumnRenamed("item4", "product_4")\
       .withColumnRenamed("item5", "product_5")\
       .withColumnRenamed("item6", "product_6")\
       .withColumnRenamed("item7", "product_7")\
       .withColumn("Unit", regexp_extract(col("Unit"), r"(\b(?:kg)(?:\s*CO2e)?\b)", 1))

items_df = items_df.select("commodity_code", "product_1", "product_2", "product_3", "product_4",
                            "product_5", "product_6", "product_7","product_count",
                            "Substance", "Unit"
                            )

items_df.createOrReplaceTempView("commodities")

result = spark.sql("""with cte as (
                            select commodity_code, product_count, current_date() as date, current_timestamp() as date_timestamp
                            from commodities
                            group by commodity_code, product_count)
                            select commodity_code, max(product_count) as product_count,
                            year(date) as year,
                            month(date) as month,
                            day(date) as day,
                            hour(date_timestamp) as hour,
                            minute(date_timestamp) as minutes
                            from cte
                            group by commodity_code, date, date_timestamp
                            order by commodity_code""")

result.show(1000, truncate=False)