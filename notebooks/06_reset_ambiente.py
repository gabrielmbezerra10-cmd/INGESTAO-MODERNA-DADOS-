# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Reset do ambiente
# MAGIC Apaga as tabelas Bronze, a quarentena, o log, os arquivos da landing e os checkpoints, para refazer as execuções oficiais do zero. Após apagado, basta rodar o Job `mflix_pipeline`: a tarefa `setup` recria a estrutura.
# MAGIC
# MAGIC **Irreversível.** A célula 3 só apaga se o widget `confirmacao` tiver o texto `APAGAR`.

# COMMAND ----------

import json
import os
import shutil

import yaml

dbutils.widgets.text("confirmacao", "APAGAR", "Digite APAGAR para confirmar")

# COMMAND ----------

# Lista o que será apagado
with open("../config/pipeline_config.yaml", encoding="utf-8") as f:
    cfg = yaml.safe_load(f)
with open("../config/collections.json", encoding="utf-8") as f:
    colecoes = list(json.load(f))

cat = cfg["catalogo"]
bronze = f"{cat}.{cfg['schemas']['bronze']}"

tabelas = [f"{bronze}.{c}" for c in colecoes]
tabelas += [f"{bronze}.{cfg['tabelas']['log']}", f"{bronze}.{cfg['tabelas']['quarentena']}"]
tabelas += [f"{bronze}.{t.name}" for t in spark.catalog.listTables(bronze) if t.name.startswith("teste_")]

pastas = [
    f"/Volumes/{cat}/{cfg['schemas']['landing']}/{cfg['volumes']['landing']}",
    f"/Volumes/{cat}/{cfg['schemas']['bronze']}/{cfg['volumes']['checkpoints']}",
]

print("Tabelas que serão apagadas:")
for tabela in tabelas:
    print("  ", tabela)
print("Pastas que serão esvaziadas (os volumes continuam existindo):")
for pasta in pastas:
    print("  ", pasta, sorted(os.listdir(pasta)) if os.path.isdir(pasta) else "(não existe)")

# COMMAND ----------

# Apaga o que foi listado acima, mas só com confirmação via widget

if dbutils.widgets.get("confirmacao") != "APAGAR":
    raise ValueError("Nada foi apagado: digite APAGAR no widget confirmacao e rode esta célula de novo")

for tabela in tabelas:
    spark.sql(f"DROP TABLE IF EXISTS {tabela}")
    print("Tabela apagada:", tabela)

for pasta in pastas:
    if not os.path.isdir(pasta):
        continue
    for item in os.listdir(pasta):
        caminho = os.path.join(pasta, item)
        if os.path.isdir(caminho):
            shutil.rmtree(caminho)
        else:
            os.remove(caminho)
    print("Pasta esvaziada:", pasta)

dbutils.widgets.removeAll()
print("Ambiente zerado. Próximo passo: rodar o Job mflix_pipeline.")
