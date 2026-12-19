# Clima horário da API à Gold (Open-Meteo, Databricks Free Edition)

## A API
[Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) (`archive-api.open-meteo.com`) + [Geocoding API](https://open-meteo.com/en/docs/geocoding-api). Sem chave (desafio do requisito 10 não se aplica; mesmo assim `.gitignore` bloqueia `.env`/tokens).
- Resposta em JSON, séries horárias em arrays paralelos (`hourly.time`, `hourly.temperature_2m`, ...).
- Datas em ISO 8601 sem fuso (`2024-01-01T00:00`), no fuso pedido (`America/Sao_Paulo`).
- A API **não informa total** nem id nem data de atualização. Veja "Decisões".
- Fatia natural (parâmetro): **cidade**.

## A pergunta de negócio
> Como é o clima de uma cidade ao longo do tempo: quais dias têm maior amplitude térmica e quais meses são os mais chuvosos e mais frios?

## Desenho das camadas
```
Open-Meteo API ──(01_extracao)──► landing (volume)  cidade=<slug>/ano=<AAAA>/<AAAA-MM>.json
                                     │
                       (02_bronze, widget cidade)
                                     ▼
                    bronze.clima_horario_<slug>   (cru, 1 linha por hora, overwrite a partir da landing)
                                     │
                       (03_silver, widget cidade)
                                     ▼
                    silver.clima_horario          (contrato + DQ + MERGE idempotente)
                                     │
                              (04_gold)
                                     ▼
                    gold.clima_diario · gold.clima_mensal
```
Catálogo `projeto_clima` · schemas `bronze`, `silver`, `gold` · volume `projeto_clima.bronze.landing`.

| Task do Job | Notebook | Depende de |
|---|---|---|
| setup | `00_setup.py` | — |
| extracao | `01_extracao.py` | setup |
| bronze | `02_bronze.py` | extracao |
| silver | `03_silver.py` | bronze |
| gold | `04_gold.py` | silver |

## Decisões
- **Grão da Silver:** uma linha por cidade por hora.
- **Chave:** (`cidade`, `data_hora`). A API não tem id; a combinação é única por definição (R1 garante).
- **Versão:** a API não tem campo de última atualização. Critério escolhido: `_metadata.file_modification_time` do arquivo na landing. Motivo: é estável entre execuções (o segundo MERGE mexe em 0 linhas) e muda exatamente quando o dado é re-extraído (`reextrair=true`), que é quando uma atualização faz sentido. O `ingerido_em` da Bronze não serve: muda a cada execução.
- **Conferência da extração:** sem total na API, a contagem esperada vem do calendário (dias × 24 horas) e é comparada com as horas lidas de cada arquivo.
- **Escopo:** horas com as 4 medidas nulas (dado ainda não consolidado pela API) saem da Silver. As contagens (bronze, descartadas, seguem) são impressas no notebook a cada execução.
- **Data quality (R1–R6):** R1 chave nula/repetida → Job falha; R2 data futura → sai da Silver; R3–R6 (temperatura, umidade, precipitação, vento fora do intervalo plausível) → ficam marcadas em `dq_flag`. Os limites devem ser conferidos contra o perfil da Bronze (célula de perfil no notebook) na primeira execução.
- **Gold:** linhas com `dq_flag` ficam fora das agregações. Conferência de horas e chuva contra a Silver nas duas tabelas.
- **Idempotência:** extração pula arquivos existentes; Bronze recriada a partir da landing; Silver via MERGE com condição de versão; Gold com `CREATE OR REPLACE`.

## Como rodar
1. Crie o Git folder no Databricks apontando para este repositório.
2. Edite `workspace.host` em `databricks.yml`.
3. `databricks bundle validate && databricks bundle deploy -t dev`
4. `databricks bundle run pipeline_clima -t dev` (ou `--params cidade=Londrina`)

Parâmetros do Job: `catalog`, `cidade`, `data_inicio`, `data_fim`, `reextrair`.
