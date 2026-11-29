import os

from pyspark.sql import SparkSession


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'
ORDER_ITEMS_PATH = f"s3a://{BUCKET}/raw/order_items"

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

# Почему невозможна инкрементальная загрузка по окну:
# В таблице public.order_items нет колонки с датой или временем создания/изменения
# (только order_id, product_id, quantity, unit_price, discount_amount).
# Без временного поля невозможно выделить окно [LOAD_DATE - 3 дня; LOAD_DATE) и
# определить партицию даты без JOIN с public.orders, поэтому raw-слой перечитывает
# таблицу полным снимком без partitionBy.
query = """
    SELECT order_id
         , product_id
         , quantity
         , unit_price
         , discount_amount
    FROM public.order_items
"""

df_order_items = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Полная перезапись без partitionBy — идемпотентно при любом числе запусков
(
    df_order_items.write
    .format("parquet")
    .mode("overwrite")
    .save(ORDER_ITEMS_PATH)
)

print(f"Сохранено: {ORDER_ITEMS_PATH}, строк: {df_order_items.count()}")
spark.stop()
