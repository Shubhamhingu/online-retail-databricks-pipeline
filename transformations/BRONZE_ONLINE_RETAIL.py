from pyspark.sql.functions import *
from pyspark import pipelines as dp

tab_rules = {
    "valid_invoice": "InvoiceNo IS NOT NULL",
    "valid_customer": "CustomerID IS NOT NULL",
    "positive_quantity": "Quantity > 0",
    "positive_price": "UnitPrice > 0",
    "valid_date": "InvoiceDate IS NOT NULL"
}

@dp.table(name="online_retail_bronze")
@dp.expect_all_or_drop(tab_rules)
def online_retail_bronze():
    return spark.readStream.table("online_retail_catalog.online_retail_schema.online_retail")

