# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver com contrato
# MAGIC **Grão:** uma linha por cidade por hora (`cidade`, `data_hora`).
# MAGIC **Chave do MERGE:** (`cidade`, `data_hora`). A API não traz id nem data de atualização.
# MAGIC **Versão:** `versao` = data de modificação do arquivo na landing (`_metadata.file_modification_time`).
# MAGIC Arquivo re-extraído = versão mais nova = linha atualizada. Mesmo arquivo = versão igual = 0 linhas mexidas.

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
bronze  = f"{catalog}.bronze.clima_horario_{cs}"
silver  = f"{catalog}.silver.clima_horario"

# COMMAND ----------
# MAGIC %md ## Contrato: schema explícito, COMMENT nas colunas

# COMMAND ----------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver} (
  cidade          STRING    NOT NULL COMMENT 'Chave: slug da cidade (ex.: curitiba)',
  data_hora       TIMESTAMP NOT NULL COMMENT 'Chave: hora da observação, horário local America/Sao_Paulo',
  temperatura_c   DOUBLE    COMMENT 'Temperatura do ar a 2 m, em graus Celsius',
  umidade_pct     DOUBLE    COMMENT 'Umidade relativa a 2 m, em % (0 a 100)',
  precipitacao_mm DOUBLE    COMMENT 'Precipitação na hora anterior, em mm',
  vento_kmh       DOUBLE    COMMENT 'Velocidade do vento a 10 m, em km/h',
  dq_flag         STRING    COMMENT 'NULL = passou em todas as regras; senão, regras violadas separadas por vírgula',
  versao          TIMESTAMP NOT NULL COMMENT 'Versão da linha: modificação do arquivo na landing. MERGE só atualiza se for mais nova',
  arquivo_origem  STRING    COMMENT 'Arquivo da landing de onde a linha veio'
)
COMMENT 'Silver: clima horário. Grão = 1 linha por cidade por hora. Chave = (cidade, data_hora). Versão = modificação do arquivo da landing.'
""")

# COMMAND ----------
# MAGIC %md ## Olhar o dado antes de escrever as regras (perfil da Bronze)

# COMMAND ----------
b = spark.table(bronze)
display(b.select(
    F.count("*").alias("linhas"),
    F.min("time").alias("min_time"), F.max("time").alias("max_time"),
    F.min("temperature_2m").alias("temp_min"), F.max("temperature_2m").alias("temp_max"),
    F.min("relative_humidity_2m").alias("umid_min"), F.max("relative_humidity_2m").alias("umid_max"),
    F.min("precipitation").alias("prec_min"), F.max("precipitation").alias("prec_max"),
    F.min("wind_speed_10m").alias("vento_min"), F.max("wind_speed_10m").alias("vento_max"),
    F.sum(F.col("temperature_2m").isNull().cast("int")).alias("temp_nula"),
    F.sum(F.col("relative_humidity_2m").isNull().cast("int")).alias("umid_nula"),
    F.sum(F.col("precipitation").isNull().cast("int")).alias("prec_nula"),
    F.sum(F.col("wind_speed_10m").isNull().cast("int")).alias("vento_nula"),
))
# Ajuste os limites das regras R3..R6 abaixo se o perfil mostrar que a realidade da sua cidade pede outro intervalo.

# COMMAND ----------
# MAGIC %md ## Tipagem e decisão de escopo

# COMMAND ----------
tipado = b.select(
    "cidade",
    F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm").alias("data_hora"),
    F.col("temperature_2m").cast("double").alias("temperatura_c"),
    F.col("relative_humidity_2m").cast("double").alias("umidade_pct"),
    F.col("precipitation").cast("double").alias("precipitacao_mm"),
    F.col("wind_speed_10m").cast("double").alias("vento_kmh"),
    F.col("arquivo_modificado_em").alias("versao"),
    "arquivo_origem",
)

# ESCOPO (decisão): a API devolve a hora mesmo quando ainda não há dado consolidado (tudo nulo,
# típico dos últimos dias). Linha com as 4 medidas nulas não carrega informação: fica fora da Silver.
todas_nulas = (F.col("temperatura_c").isNull() & F.col("umidade_pct").isNull()
               & F.col("precipitacao_mm").isNull() & F.col("vento_kmh").isNull())
n_bronze  = tipado.count()
n_fora    = tipado.filter(todas_nulas).count()
escopo    = tipado.filter(~todas_nulas)
n_escopo  = escopo.count()
print(f"ESCOPO -> bronze={n_bronze} | descartadas (4 medidas nulas)={n_fora} | seguem={n_escopo}")
assert n_bronze == n_fora + n_escopo

# COMMAND ----------
# MAGIC %md
# MAGIC ## Data quality (regras escritas a partir do perfil acima)
# MAGIC | Regra | Condição violada | Ação |
# MAGIC |---|---|---|
# MAGIC | R1 | chave nula ou repetida (`cidade`,`data_hora`) | **Job falha** |
# MAGIC | R2 | `data_hora` no futuro | **sai da Silver** |
# MAGIC | R3 | temperatura fora de [-30, 50] °C | **marca** em `dq_flag` |
# MAGIC | R4 | umidade fora de [0, 100] % | **marca** |
# MAGIC | R5 | precipitação < 0 ou > 200 mm/h | **marca** |
# MAGIC | R6 | vento < 0 ou > 250 km/h | **marca** |

# COMMAND ----------
r1_nulo = escopo.filter(F.col("cidade").isNull() | F.col("data_hora").isNull()).count()
r1_dup  = escopo.groupBy("cidade", "data_hora").count().filter("count > 1").count()
r2 = F.col("data_hora") > F.current_timestamp()
r3 = (F.col("temperatura_c") < -30) | (F.col("temperatura_c") > 50)
r4 = (F.col("umidade_pct") < 0) | (F.col("umidade_pct") > 100)
r5 = (F.col("precipitacao_mm") < 0) | (F.col("precipitacao_mm") > 200)
r6 = (F.col("vento_kmh") < 0) | (F.col("vento_kmh") > 250)

contagens = escopo.agg(*[F.sum(F.coalesce(c, F.lit(False)).cast("int")).alias(n)
                         for n, c in [("R2_futuro", r2), ("R3_temp", r3), ("R4_umid", r4),
                                      ("R5_precip", r5), ("R6_vento", r6)]]).first().asDict()
relatorio = [("R1_chave_nula", r1_nulo, "FALHA"), ("R1_chave_duplicada", r1_dup, "FALHA"),
             ("R2_futuro", contagens["R2_futuro"], "SAI"), ("R3_temp", contagens["R3_temp"], "MARCA"),
             ("R4_umid", contagens["R4_umid"], "MARCA"), ("R5_precip", contagens["R5_precip"], "MARCA"),
             ("R6_vento", contagens["R6_vento"], "MARCA")]
display(spark.createDataFrame(relatorio, "regra string, linhas_violam long, acao string"))

assert r1_nulo == 0 and r1_dup == 0, f"R1 violada: nulos={r1_nulo}, duplicadas={r1_dup}. Job falha por decisão."

# COMMAND ----------
flags = F.concat_ws(",",
    F.when(F.coalesce(r3, F.lit(False)), "R3_temp"),
    F.when(F.coalesce(r4, F.lit(False)), "R4_umid"),
    F.when(F.coalesce(r5, F.lit(False)), "R5_precip"),
    F.when(F.coalesce(r6, F.lit(False)), "R6_vento"))

final = (escopo.filter(~F.coalesce(r2, F.lit(False)))          # R2: futuro sai
         .withColumn("dq_flag", F.when(flags == "", F.lit(None)).otherwise(flags))
         .select("cidade", "data_hora", "temperatura_c", "umidade_pct", "precipitacao_mm",
                 "vento_kmh", "dq_flag", "versao", "arquivo_origem"))
final.createOrReplaceTempView("stg_silver")
print("linhas que vão para o MERGE:", final.count())

# COMMAND ----------
# MAGIC %md ## MERGE por chave com condição de versão (rodado duas vezes: o segundo mexe em 0 linhas)

# COMMAND ----------
MERGE = f"""
MERGE INTO {silver} AS t
USING stg_silver AS s
ON t.cidade = s.cidade AND t.data_hora = s.data_hora
WHEN MATCHED AND s.versao > t.versao THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""
m1 = spark.sql(MERGE).first().asDict()
m2 = spark.sql(MERGE).first().asDict()
print("1º MERGE:", m1)
print("2º MERGE:", m2)
assert m2.get("num_updated_rows", 0) == 0 and m2.get("num_inserted_rows", 0) == 0, "MERGE não é idempotente"
print("Idempotência OK: segundo MERGE mexeu em 0 linhas")

# COMMAND ----------
display(spark.sql(f"SELECT cidade, count(*) linhas, min(data_hora) de, max(data_hora) ate, count(dq_flag) marcadas FROM {silver} GROUP BY cidade"))
