# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração para a landing
# MAGIC API: Open-Meteo Historical Weather (`archive-api.open-meteo.com`), sem chave.
# MAGIC
# MAGIC - 1 chamada por mês, 1 arquivo por mês: `landing/open_meteo/cidade=<slug>/ano=<AAAA>/<AAAA-MM>.json`
# MAGIC - Idempotente: arquivo que já existe não é baixado de novo (use `reextrair=true` para forçar)
# MAGIC - Conferência: horas que vieram em cada arquivo x horas esperadas pelo calendário (dias x 24)

# COMMAND ----------
import calendar, json, os, re, time, unicodedata
from datetime import date, timedelta
import requests

dbutils.widgets.text("catalog", "projeto_clima")
dbutils.widgets.text("cidade", "Curitiba")
dbutils.widgets.text("data_inicio", "2024-01-01")
dbutils.widgets.text("data_fim", "2025-12-31")
dbutils.widgets.text("pais", "BR")
dbutils.widgets.dropdown("reextrair", "false", ["false", "true"])

catalog   = dbutils.widgets.get("catalog")
cidade    = dbutils.widgets.get("cidade").strip()
ini       = date.fromisoformat(dbutils.widgets.get("data_inicio"))
fim       = date.fromisoformat(dbutils.widgets.get("data_fim"))
pais      = dbutils.widgets.get("pais")
reextrair = dbutils.widgets.get("reextrair") == "true"

def slug(s: str) -> str:
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")

cs   = slug(cidade)
raiz = f"/Volumes/{catalog}/bronze/landing/open_meteo"
base = f"{raiz}/cidade={cs}"
os.makedirs(f"{raiz}/_meta", exist_ok=True)
assert ini <= fim, "data_inicio maior que data_fim"

API  = "https://archive-api.open-meteo.com/v1/archive"
GEO  = "https://geocoding-api.open-meteo.com/v1/search"
VARS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"

def get_json(url, params, tentativas=5):
    for i in range(tentativas):
        r = requests.get(url, params=params, timeout=60)
        if r.status_code == 200:
            return r.json()
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(5 * 2 ** i)          # limite de requisições: espera e tenta de novo
            continue
        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:300]}")
    raise RuntimeError(f"Falhou após {tentativas} tentativas: {url}")

# COMMAND ----------
# MAGIC %md ## Geocodificação (cidade -> latitude/longitude), guardada no volume

# COMMAND ----------
geo_path = f"{raiz}/_meta/{cs}_geocoding.json"
if os.path.exists(geo_path):
    geo = json.load(open(geo_path))
else:
    res = get_json(GEO, {"name": cidade, "count": 1, "language": "pt", "format": "json", "countryCode": pais})
    assert res.get("results"), f"Cidade não encontrada: {cidade}"
    geo = res["results"][0]
    json.dump(geo, open(geo_path, "w"), ensure_ascii=False)
print(geo["name"], geo.get("admin1"), geo["latitude"], geo["longitude"])

# COMMAND ----------
# MAGIC %md ## Extração mês a mês + conferência

# COMMAND ----------
linhas, mes = [], ini.replace(day=1)
while mes <= fim:
    ultimo = date(mes.year, mes.month, calendar.monthrange(mes.year, mes.month)[1])
    a, b = max(mes, ini), min(ultimo, fim)
    pasta = f"{base}/ano={mes.year}"
    arq   = f"{pasta}/{mes.year}-{mes.month:02d}.json"
    os.makedirs(pasta, exist_ok=True)

    baixou = False
    if reextrair or not os.path.exists(arq):
        j = get_json(API, {
            "latitude": geo["latitude"], "longitude": geo["longitude"],
            "start_date": a.isoformat(), "end_date": b.isoformat(),
            "hourly": VARS, "timezone": "America/Sao_Paulo",
        })
        json.dump(j, open(arq, "w"))
        baixou = True
        time.sleep(1)  # gentileza com a API

    # a conferência sempre lê o que está no disco (e não o que acabou de ser baixado)
    veio     = len(json.load(open(arq))["hourly"]["time"])
    esperado = ((b - a).days + 1) * 24
    linhas.append((arq.split("/")[-1], str(a), str(b), esperado, veio, veio == esperado, baixou))
    mes = ultimo + timedelta(days=1)

conf = spark.createDataFrame(linhas, "arquivo string, de string, ate string, horas_esperadas int, horas_vieram int, ok boolean, baixado_agora boolean")
display(conf)

tot_esp = sum(l[3] for l in linhas); tot_veio = sum(l[4] for l in linhas)
print(f"TOTAL esperado={tot_esp} | veio={tot_veio} | arquivos={len(linhas)}")
assert tot_esp == tot_veio and all(l[5] for l in linhas), "Conferência falhou: horas que vieram != horas esperadas"
print("Conferência OK")
