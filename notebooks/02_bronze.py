# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze (parametrizada)
# MAGIC Um notebook só. A fatia (`cidade`) é o widget; a pasta da landing e a tabela saem dela:
# MAGIC `bronze.clima_horario_<slug>`.
# MAGIC
# MAGIC Bronze = dado como veio, uma linha por hora, sem tipar nem filtrar. Só ganha colunas de rastreio.
# MAGIC A landing é a fonte da verdade, então a Bronze é recriada a cada execução (CREATE/overwrite idempotente).

# COMMAND ----------
import re, unicodedata
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "projeto_clima")
dbutils.widgets.text("cidade", "Curitiba")
catalog = dbutils.widgets.get("catalog")
cidade  = dbutils.widgets.get("cidade").strip()

def slug(s):
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")

cs      = slug(cidade)
origem  = f"/Volumes/{catalog}/bronze/landing/open_meteo/cidade={cs}/ano=*/*.json"
tabela  = f"{catalog}.bronze.clima_horario_{cs}"
print("landing:", origem, "\ntabela :", tabela)

# COMMAND ----------
raw = spark.read.option("multiLine", True).json(origem)

h = raw.select(
    F.col("_metadata.file_path").alias("arquivo_origem"),
    F.col("_metadata.file_modification_time").alias("arquivo_modificado_em"),
    F.col("latitude"), F.col("longitude"),
    F.col("hourly.time").alias("time"),
    F.col("hourly.temperature_2m").alias("temperature_2m"),
    F.col("hourly.relative_humidity_2m").alias("relative_humidity_2m"),
    F.col("hourly.precipitation").alias("precipitation"),
    F.col("hourly.wind_speed_10m").alias("wind_speed_10m"),
)

bronze = (h.select(
            "arquivo_origem", "arquivo_modificado_em", "latitude", "longitude",
            F.explode(F.arrays_zip("time", "temperature_2m", "relative_humidity_2m",
                                   "precipitation", "wind_speed_10m")).alias("x"))
          .select(
            F.lit(cs).alias("cidade"),
            F.col("x.time").alias("time"),
            F.col("x.temperature_2m").alias("temperature_2m"),
            F.col("x.relative_humidity_2m").alias("relative_humidity_2m"),
            F.col("x.precipitation").alias("precipitation"),
            F.col("x.wind_speed_10m").alias("wind_speed_10m"),
            "latitude", "longitude", "arquivo_origem", "arquivo_modificado_em",
            F.current_timestamp().alias("ingerido_em")))

(bronze.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela))
spark.sql(f"COMMENT ON TABLE {tabela} IS 'Bronze: clima horário da Open-Meteo para {cidade}, como veio da API (uma linha por hora, sem tipagem)'")

# COMMAND ----------
# MAGIC %md ## Conferência: linhas da Bronze x horas contadas nos JSONs da landing

# COMMAND ----------
na_landing = raw.select(F.sum(F.size("hourly.time"))).first()[0]
na_bronze  = spark.table(tabela).count()
print(f"landing={na_landing} | bronze={na_bronze}")
assert na_landing == na_bronze, "Bronze difere da landing"
display(spark.table(tabela).limit(5))
