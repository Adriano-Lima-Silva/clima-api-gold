# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold
# MAGIC Duas tabelas, cada uma responde a uma pergunta. Linhas da Silver com `dq_flag` preenchido
# MAGIC ficam **fora** das agregações (decisão: número duvidoso não entra em média nem em soma).
# MAGIC Cada tabela é `CREATE OR REPLACE` (idempotente) e tem conferência da soma contra a Silver.

# COMMAND ----------
dbutils.widgets.text("catalog", "projeto_clima")
catalog = dbutils.widgets.get("catalog")
silver  = f"{catalog}.silver.clima_horario"

# COMMAND ----------
# MAGIC %md ## Gold 1 · `clima_diario` — Como foi o clima de cada dia (amplitude térmica, chuva, vento)?

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.clima_diario
COMMENT 'Gold: resumo diário por cidade. Pergunta: como foi cada dia (temperatura média/mín/máx, amplitude, chuva total, vento máximo)? Só linhas da Silver sem dq_flag.'
AS
SELECT cidade,
       CAST(data_hora AS DATE)              AS data,
       COUNT(*)                             AS horas_validas,
       ROUND(AVG(temperatura_c), 1)         AS temp_media_c,
       MIN(temperatura_c)                   AS temp_min_c,
       MAX(temperatura_c)                   AS temp_max_c,
       ROUND(MAX(temperatura_c) - MIN(temperatura_c), 1) AS amplitude_termica_c,
       SUM(precipitacao_mm)                 AS precipitacao_total_mm,
       MAX(vento_kmh)                       AS vento_max_kmh
FROM {silver}
WHERE dq_flag IS NULL
GROUP BY cidade, CAST(data_hora AS DATE)
""")

# COMMAND ----------
# MAGIC %md ## Gold 2 · `clima_mensal` — Quais os meses mais chuvosos e mais frios?

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.clima_mensal
COMMENT 'Gold: resumo mensal por cidade. Pergunta: quais meses são mais chuvosos e mais frios? Dia chuvoso = dia com 1 mm ou mais. Só linhas da Silver sem dq_flag.'
AS
WITH dia AS (
  SELECT cidade, CAST(data_hora AS DATE) AS data,
         SUM(precipitacao_mm) AS chuva_dia
  FROM {silver} WHERE dq_flag IS NULL
  GROUP BY cidade, CAST(data_hora AS DATE)
),
chuva AS (
  SELECT cidade, YEAR(data) AS ano, MONTH(data) AS mes,
         SUM(CASE WHEN chuva_dia >= 1 THEN 1 ELSE 0 END) AS dias_chuvosos
  FROM dia GROUP BY cidade, YEAR(data), MONTH(data)
),
mes AS (
  SELECT cidade, YEAR(data_hora) AS ano, MONTH(data_hora) AS mes,
         COUNT(*) AS horas_validas,
         ROUND(AVG(temperatura_c), 1) AS temp_media_c,
         MIN(temperatura_c) AS temp_min_c,
         MAX(temperatura_c) AS temp_max_c,
         SUM(precipitacao_mm) AS precipitacao_total_mm
  FROM {silver} WHERE dq_flag IS NULL
  GROUP BY cidade, YEAR(data_hora), MONTH(data_hora)
)
SELECT m.*, c.dias_chuvosos
FROM mes m JOIN chuva c USING (cidade, ano, mes)
""")

# COMMAND ----------
# MAGIC %md ## Conferência da soma contra a Silver

# COMMAND ----------
s = spark.sql(f"SELECT COUNT(*) n, SUM(precipitacao_mm) chuva FROM {silver} WHERE dq_flag IS NULL").first()
d = spark.sql(f"SELECT SUM(horas_validas) n, SUM(precipitacao_total_mm) chuva FROM {catalog}.gold.clima_diario").first()
m = spark.sql(f"SELECT SUM(horas_validas) n, SUM(precipitacao_total_mm) chuva FROM {catalog}.gold.clima_mensal").first()
print(f"silver: horas={s.n}, chuva={s.chuva}\ndiario: horas={d.n}, chuva={d.chuva}\nmensal: horas={m.n}, chuva={m.chuva}")

for nome, g in [("clima_diario", d), ("clima_mensal", m)]:
    assert g.n == s.n, f"{nome}: horas diferem da Silver"
    assert abs((g.chuva or 0) - (s.chuva or 0)) < 1e-6, f"{nome}: precipitação difere da Silver"
print("Conferência OK: Gold bate com a Silver")

# COMMAND ----------
display(spark.sql(f"SELECT * FROM {catalog}.gold.clima_mensal ORDER BY precipitacao_total_mm DESC LIMIT 10"))
