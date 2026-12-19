# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Cria o catálogo próprio, os schemas `bronze`, `silver`, `gold` e o volume `landing`.
# MAGIC Idempotente: pode rodar quantas vezes quiser.

# COMMAND ----------
dbutils.widgets.text("catalog", "projeto_clima")
catalog = dbutils.widgets.get("catalog")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'Projeto: clima horário (Open-Meteo) da API à Gold'")
for schema, desc in [
    ("bronze", "Dado cru da API, uma tabela por cidade, mais o volume landing"),
    ("silver", "Dado tipado, com contrato, qualidade e MERGE idempotente"),
    ("gold",   "Tabelas analíticas que respondem perguntas de negócio"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{desc}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing COMMENT 'JSONs crus da API Open-Meteo, por cidade/ano/mês'")

# COMMAND ----------
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
display(spark.sql(f"SHOW VOLUMES IN {catalog}.bronze"))
