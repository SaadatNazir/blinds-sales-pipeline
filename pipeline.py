# Blinds sales pipeline: runs by itself every night
# bronze (as it arrived) -> silver (clean) -> gold (star schema)

import os
import shutil
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr

# work in the folder where this file is, because the timer starts somewhere else
os.chdir(os.path.dirname(os.path.abspath(__file__)))

spark = SparkSession.builder.master("local[*]").appName("blinds").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


# ---------- the log ----------

def log(message):
    line = datetime.now().strftime("%Y-%m-%d %H:%M:%S") + "  " + message
    print(line)
    with open("pipeline.log", "a") as f:
        f.write(line + "\n")


# ---------- the cleaning recipes ----------

def clean_orders(orders):
    orders = orders.withColumn("customer", expr("trim(customer)"))
    orders = orders.withColumn("product", expr("initcap(trim(product))"))
    orders = orders.dropDuplicates()
    orders = orders.fillna({"customer": "Unknown", "product": "Unknown"})
    orders = orders.withColumn("price", expr("try_cast(replace(replace(price, '£', ''), ',', '') as decimal(10,2))"))
    orders = orders.withColumn("qty", expr("cast(qty as int)"))
    orders = orders.withColumn("order_date", expr("to_date(order_date, 'dd/MM/yyyy')"))
    orders = orders.withColumn("amount", expr("price * qty"))
    return orders

def clean_customers(customers):
    customers = customers.withColumn("customer", expr("trim(customer)"))
    customers = customers.dropDuplicates()
    customers = customers.withColumn("joined_date", expr("to_date(joined_date, 'yyyy-MM-dd')"))
    return customers

def clean_products(products):
    products = products.withColumn("product", expr("initcap(trim(product))"))
    products = products.dropDuplicates()
    return products


# ---------- the guard ----------

def check_orders(orders):
    rows = orders.count()
    different_ids = orders.select("order_id").distinct().count()
    no_date = orders.filter("order_date is null").count()

    if rows == 0:
        raise Exception("STOP: the file is empty")
    if rows != different_ids:
        raise Exception("STOP: an order number is there twice")
    if no_date > 0:
        raise Exception("STOP: an order has no date")

    log("Checks passed: " + str(rows) + " orders")


# ---------- the bookmark ----------

def find_new_folders():
    done = []
    if os.path.exists("bookmark.txt"):              # on the first night there is no bookmark yet
        done = open("bookmark.txt").read().split()

    new_folders = []
    for name in sorted(os.listdir("bronze/orders")):
        if name.startswith("20") and name not in done:
            new_folders.append(name)
    return new_folders


# ---------- bronze to silver ----------

def load_folder(folder):
    raw_new = spark.read.csv("bronze/orders/" + folder + "/orders.csv", header=True)
    new_orders = clean_orders(raw_new)
    check_orders(new_orders)

    if os.path.exists("silver/orders"):
        # upsert: take out the old versions, then add tonight's orders
        old_orders = spark.read.parquet("silver/orders")
        unchanged = old_orders.join(new_orders, "order_id", "left_anti")
        all_orders = unchanged.unionByName(new_orders)
    else:
        all_orders = new_orders                     # the first night: nothing to update

    # save beside the old one, then swap
    all_orders.write.mode("overwrite").parquet("silver/orders_new")
    shutil.rmtree("silver/orders", ignore_errors=True)
    shutil.move("silver/orders_new", "silver/orders")


# ---------- silver to gold ----------

def newest_file(table):
    folders = [name for name in os.listdir("bronze/" + table) if name.startswith("20")]
    return "bronze/" + table + "/" + max(folders) + "/" + table + ".csv"

def build_gold():
    orders = spark.read.parquet("silver/orders")

    customers = clean_customers(spark.read.csv(newest_file("customers"), header=True))
    products = clean_products(spark.read.csv(newest_file("products"), header=True))
    customers.write.mode("overwrite").parquet("silver/customers")
    products.write.mode("overwrite").parquet("silver/products")

    # who and what, each with one Unknown row
    unknown_customer = spark.createDataFrame([("-1", "Unknown", "Unknown", None)], customers.schema)
    dim_customer = customers.unionByName(unknown_customer)
    unknown_product = spark.createDataFrame([("-1", "Unknown", "Unknown", "Unknown")], products.schema)
    dim_products = products.unionByName(unknown_product)

    # when: one row for every day until today
    orders.createOrReplaceTempView("orders")
    dim_date = spark.sql("""
        SELECT explode(sequence(trunc(min(order_date), 'MM'), greatest(max(order_date), current_date()))) AS order_date
        FROM orders
    """)
    dim_date = dim_date.withColumn("month", expr("date_format(order_date, 'yyyy-MM')"))
    dim_date = dim_date.withColumn("day_name", expr("date_format(order_date, 'EEEE')"))

    # the sales, with IDs instead of names
    fact_sales = orders.join(dim_customer.select("customer_id", "customer"), "customer", "left")
    fact_sales = fact_sales.join(dim_products.select("product_id", "product"), "product", "left")
    fact_sales = fact_sales.select("order_id", "order_date", "customer_id", "product_id", "city", "qty", "price", "amount")

    # check before saving
    rows = fact_sales.count()
    if rows != orders.count():
        raise Exception("STOP: orders were lost or doubled in the join")
    if fact_sales.filter("customer_id is null or product_id is null").count() > 0:
        raise Exception("STOP: an order has a customer or product that is not on the list")

    fact_sales.write.mode("overwrite").parquet("gold/fact_sales")
    dim_customer.write.mode("overwrite").parquet("gold/dim_customer")
    dim_products.write.mode("overwrite").parquet("gold/dim_products")
    dim_date.write.mode("overwrite").parquet("gold/dim_date")

    total = fact_sales.selectExpr("sum(amount)").first()[0]
    log("Gold is ready: " + str(rows) + " orders, total " + str(total))


# ---------- the boss ----------

def run_pipeline():
    log("Pipeline started")
    new_folders = find_new_folders()
    if len(new_folders) == 0:
        log("Nothing new tonight")
    for folder in new_folders:
        load_folder(folder)
        build_gold()
        with open("bookmark.txt", "a") as f:        # tick, last of all
            f.write(folder + "\n")
        log("Loaded " + folder)
    log("Pipeline finished")

def run_with_retries():
    for attempt in [1, 2, 3]:
        try:
            run_pipeline()
            return
        except Exception as error:
            log("Try " + str(attempt) + " failed: " + str(error))
            time.sleep(10)
    log("GAVE UP after 3 tries. Someone needs to look")

run_with_retries()
