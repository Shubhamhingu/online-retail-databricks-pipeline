from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.table(name="online_retail_silver")
def online_retail_silver():
    df = spark.readStream.table("online_retail_bronze")

    df = df.withColumn("Quantity", col("Quantity").cast("int"))
    df = df.withColumn("UnitPrice", col("UnitPrice").cast("float"))
    df = df.withColumn("InvoiceDate", col("InvoiceDate").cast("timestamp"))
    df = df.withColumn("CustomerID", col("CustomerID").cast("int"))

    # Derived columns
    df = df.withColumn("line_revenue", col("Quantity") * col("UnitPrice"))
    df = df.withColumn("Country", upper(col("Country")))
    df = df.withColumn("Description", trim(col("Description")))

    df = df.withColumn("date", date_trunc("day", col("InvoiceDate")))
    df = df.withColumn("invoice_day", date_format(col("InvoiceDate"), "EEEE"))
    df = df.withColumn("invoice_hour", date_format(col("InvoiceDate"),"HH"))
    df = df.withColumn("invoice_month", date_format(col("InvoiceDate"),"MM"))
    df = df.withColumn("invoice_year", date_format(col("InvoiceDate"), "yyyy"))

    # Cancel flag
    df = df.withColumn(
        "is_cancelled",
        when(col("InvoiceNo").startswith("C"), 1).otherwise(0)
    )

    # Remove duplicates
    df = df.dropDuplicates(
        ["InvoiceNo", "StockCode", "InvoiceDate", "CustomerID"]
    )

    return df
