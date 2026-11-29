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
CUSTOMERS_PATH = f"s3a://{BUCKET}/raw/customers"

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

# Полный снимок справочника.
# 1) Условие «данные меняются до 3 дней» здесь не применяется: customers — маленький
#    справочник (dimension), атрибуты клиента (например, город) могут измениться в любой
#    момент, поэтому таблица всегда перечитывается целиком.
# 2) where не нужен: грузим полный снимок таблицы без фильтрации по дате.
# 3) Проверка sink_has_data не нужна: полная перезапись mode("overwrite") ведёт себя
#    одинаково и при пустом, и при заполненном приёмнике, оставаясь идемпотентной.
query = """
    SELECT customer_id
         , registered_at
         , city
         , acquisition_channel
    FROM public.customers
"""

df_customers = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Полная перезапись без partitionBy: таблица маленькая, партиционирование привело бы
# к появлению множества мелких файлов (small-files problem) без выигрыша в чтении.
(
    df_customers.write
    .format("parquet")
    .mode("overwrite")
    .save(CUSTOMERS_PATH)
)

print(f"Сохранено: {CUSTOMERS_PATH}, строк: {df_customers.count()}")
spark.stop()
