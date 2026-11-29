import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
STG_ORDERS_PATH = f"s3a://{BUCKET}/staging/stg_orders"
STG_PAYMENTS_PATH = f"s3a://{BUCKET}/staging/stg_payments"
INT_ORDERS_WITH_PAYMENTS_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # перезапись только затронутых партиций
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

# Partition pruning по окну [start_date; load_date) для stg_orders
df_stg_orders = (
    spark.read.parquet(STG_ORDERS_PATH)
    .filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))
)

# Partition pruning по окну [start_date; load_date) + pending-платежи (paid_dt IS NULL)
df_stg_payments = (
    spark.read.parquet(STG_PAYMENTS_PATH)
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

# CTE order_payments: агрегация платежей до уровня заказа
df_order_payments = (
    df_stg_payments
    .groupBy("order_id")
    .agg(
        F.count(
            F.when((F.col("payment_status") == "success") & (~F.col("is_refund")), 1)
        ).alias("successful_payments_count"),
        F.coalesce(
            F.sum(F.when((F.col("payment_status") == "success") & (~F.col("is_refund")), F.col("amount"))),
            F.lit(0),
        ).alias("paid_amount"),
        # Минус применяется к сумме после агрегации (как в SQL: coalesce(-sum(amount) filter (where is_refund), 0))
        F.coalesce(
            -F.sum(F.when(F.col("is_refund"), F.col("amount"))),
            F.lit(0),
        ).alias("refunded_amount"),
        F.min(
            F.when((F.col("payment_status") == "success") & (~F.col("is_refund")), F.col("paid_at"))
        ).alias("first_paid_at"),
        F.count(F.when(F.col("payment_status") == "success", 1)).alias("success_operations_count"),
        F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
        F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
    )
)

# LEFT JOIN заказов с агрегированными платежами; заказы без платежей сохраняются
df_int_orders_with_payments = (
    df_stg_orders.alias("o")
    .join(df_order_payments.alias("p"), on="order_id", how="left")
    .select(
        F.col("o.order_id"),
        F.col("o.customer_id"),
        F.col("o.ordered_at"),
        F.col("o.order_date"),
        F.col("o.order_status"),
        F.col("o.order_amount"),
        F.col("o.is_test_order"),
        F.coalesce(F.col("p.successful_payments_count"), F.lit(0)).alias("successful_payments_count"),
        F.coalesce(F.col("p.paid_amount"), F.lit(0)).alias("paid_amount"),
        F.coalesce(F.col("p.refunded_amount"), F.lit(0)).alias("refunded_amount"),
        (
            F.coalesce(F.col("p.paid_amount"), F.lit(0))
            - F.coalesce(F.col("p.refunded_amount"), F.lit(0))
        ).alias("net_paid_amount"),
        F.col("p.first_paid_at"),
        (
            (F.col("o.order_status") == "paid")
            & (F.coalesce(F.col("p.successful_payments_count"), F.lit(0)) > 0)
        ).alias("is_confirmed"),
        F.coalesce(F.col("p.success_operations_count"), F.lit(0)).alias("success_operations_count"),
        F.coalesce(F.col("p.failed_operations_count"), F.lit(0)).alias("failed_operations_count"),
        F.coalesce(F.col("p.pending_operations_count"), F.lit(0)).alias("pending_operations_count"),
    )
)

# Идемпотентная запись с dynamic overwrite по партиции order_date
(
    df_int_orders_with_payments.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(INT_ORDERS_WITH_PAYMENTS_PATH)
)

print(f"Сохранено: {INT_ORDERS_WITH_PAYMENTS_PATH}")
spark.stop()
