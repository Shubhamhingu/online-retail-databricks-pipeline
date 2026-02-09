from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="gold_daily_metrics")
def gold_daily_metrics():
    df = spark.read.table("online_retail_silver")
    # Ensure "date" exists in the source table
    return df.groupBy("InvoiceDate").agg(
        F.sum("line_revenue").alias("total_revenue"),
        F.countDistinct("InvoiceNo").alias("total_orders")
    )

@dp.table(name="gold_monthly_sales")
def gold_monthly_sales():
    df = spark.read.table("online_retail_silver")
    return df.groupBy("invoice_year", "invoice_month").agg(
        F.sum("line_revenue").alias("total_revenue")
    )

@dp.table(name="gold_product_performance")
def gold_product_performance():
    df = spark.read.table("online_retail_silver")
    return df.groupBy("StockCode", "Description").agg(
        F.sum("Quantity").alias("total_quantity"),
        F.sum("line_revenue").alias("total_revenue")
    )

@dp.table(name="gold_customer_metrics")
def gold_customer_metrics():
    df = spark.read.table("online_retail_silver")
    return df.groupBy("CustomerID").agg(
        F.countDistinct("InvoiceNo").alias("total_orders"),
        F.sum("line_revenue").alias("total_revenue")
    )

@dp.table(name="gold_country_metrics")
def gold_country_metrics():
    df = spark.read.table("online_retail_silver")
    return df.groupBy("Country").agg(
        F.countDistinct("InvoiceNo").alias("total_orders"),
        F.sum("line_revenue").alias("total_revenue")
    )