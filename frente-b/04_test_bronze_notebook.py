# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Laboratório de testes
# MAGIC Pasta, checkpoint e tabela são apagados na ultima célula

# COMMAND ----------

# MAGIC %run ./02_loader_bronze

# COMMAND ----------

# Preparação: ambiente de teste limpo
import hashlib
import shutil
import uuid
import copy
from datetime import datetime, timezone

cfg, _ = carregar_config()
TESTE = caminhos(cfg, "users", teste=True)
REAL = caminhos(cfg, "users")

shutil.rmtree(TESTE["origem"], ignore_errors=True)
shutil.rmtree(TESTE["checkpoint"], ignore_errors=True)
for chave in ("tabela", "quarentena"):
    spark.sql(f"DROP TABLE IF EXISTS {TESTE[chave]}")
    spark.sql(f"CREATE TABLE {TESTE[chave]} LIKE {REAL[chave]}")
os.makedirs(TESTE["origem"])
print(TESTE)

# COMMAND ----------

# MAGIC %md
# MAGIC ======================================================
# MAGIC
# MAGIC ### VERSÃO ANTIGA

# COMMAND ----------

# Gerador de arquivos no formato do contrato (VERSÃO ANTIGA)
USERS = [
    {"_id": {"$oid": "59b99db4cfa9a34dcd7885b6"}, "name": "Ned Stark", "email": "ned.stark@email.com"},
    {"_id": {"$oid": "59b99db4cfa9a34dcd7885b7"}, "name": "Robert Baratheon", "email": "robert.baratheon@email.com"},
    {"_id": {"$oid": "59b99db5cfa9a34dcd7885b8"}, "name": "Jaime Lannister", "email": "jaime.lanister@email.com"},
]

ARYA = {"_id": {"$oid": "59b99db6cfa9a34dcd7885b9"}, "name": "Arya Stark", "email": "arya.stark@email.com"}


def gravar_arquivo(docs: list[dict]) -> str:
    ingestion_id = str(uuid.uuid4())
    agora = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    caminho = f"{TESTE['origem']}/users_{agora}_{ingestion_id}.jsonl"
    with open(caminho, "w", encoding="utf-8") as f:
        for doc in docs:
            body = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
            linha = {
                "_source_id": doc["_id"]["$oid"],
                "body": body,
                "_record_hash": hashlib.sha256(body.encode("utf-8")).hexdigest(),
                "_ingestion_id": ingestion_id,
                "_source_path": "mongodb_atlas",
                "_load_type": "full",
            }
            f.write(json.dumps(linha, ensure_ascii=False) + "\n")
    return caminho


def carregar_e_contar():
    print(carregar_bronze(**TESTE))
    print("Linhas na tabela:", spark.table(TESTE["tabela"]).count())

# COMMAND ----------

# Primeira carga full
gravar_arquivo(USERS)
carregar_e_contar()

# COMMAND ----------

# rodar de novo, sem gerar arquivo novo
gravar_arquivo(USERS)
carregar_e_contar()

# COMMAND ----------

# gerando uma nova versão onde Ned tem email diferente
alterados = copy.deepcopy(USERS)
alterados[0]["email"] = "ned@winterfell.org"
gravar_arquivo(alterados)
carregar_e_contar()

display(
    spark.table(TESTE["tabela"])
    .where("_source_id = '59b99db4cfa9a34dcd7885b6'")
    .select("_source_id", "body", "_ingestion_id", "_ingestion_timestamp")
)

# COMMAND ----------

# testando gravar dois arquivos com a mesma usuária nova
gravar_arquivo([ARYA])
gravar_arquivo([ARYA])
carregar_e_contar()

# COMMAND ----------

# Fazendo o auto loader reler todos os arquivos a partir do checkpoint
shutil.rmtree(TESTE["checkpoint"])
carregar_e_contar()

# COMMAND ----------

# MAGIC %md
# MAGIC ======================================================
# MAGIC
# MAGIC ### VERSÃO NOVA

# COMMAND ----------

# Gerador de arquivos no formato do contrato
def linha(doc: dict, **mudancas) -> dict:
    body = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    registro = {
        "_source_id": doc["_id"]["$oid"],
        "body": body,
        "_record_hash": hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "_ingestion_id": str(uuid.uuid4()),
        "_source_path": "mongodb_atlas",
        "_load_type": "full",
    }
    registro.update(mudancas)
    return registro


def gravar_arquivo(linhas: list) -> None:
    agora = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    caminho = f"{TESTE['origem']}/users_{agora}_{uuid.uuid4()}.jsonl"
    with open(caminho, "w", encoding="utf-8") as f:
        for item in linhas:
            texto = item if isinstance(item, str) else json.dumps(item, ensure_ascii=False)
            f.write(texto + "\n")


def carregar_e_contar():
    print(carregar_bronze(**TESTE))
    print("Bronze:", spark.table(TESTE["tabela"]).count(),
          "| Quarentena:", spark.table(TESTE["quarentena"]).count())


def usuario(n: int, **campos) -> dict:
    return {"_id": {"$oid": f"59b99db4cfa9a34dcd7885{n:02x}"}, **campos}

# COMMAND ----------

# Testando Schema Drift

gravar_arquivo([
    linha(usuario(1, name="Ned Stark", email="ned@winterfell.org")),
    linha(usuario(2, name="Arya Stark", email="arya@winterfell.org", phone="+55 85 9999-0000")), # campo novo
    linha(usuario(3, name="Hodor")), # campo ausente
    linha(usuario(4, name="Bran Stark", email="bran@winterfell.org", age="10")), # idade como texto
    linha(usuario(5, name="Sansa Stark", email="sansa@winterfell.org", age=13)), # idade como número
])
carregar_e_contar()
display(spark.table(TESTE["tabela"]).select("_source_id", "body"))

# COMMAND ----------

# Testando linhas que quebram o estabelecido no contrato.md

ok = usuario(6, name="Jon Snow", email="jon@nightswatch.org")
adulterada = linha(usuario(7, name="Theon"))
adulterada["body"] = adulterada["body"].replace("Theon", "Reek")  # body mudou depois do hash

gravar_arquivo([
    linha(ok),                                                 # válida
    '{"_source_id": "59b99db4cfa9a34dcd788599", "body": ',     # JSON cortado no meio
    linha(usuario(8, name="Sem id"), _source_id=None),         # _source_id nulo
    linha(usuario(9, name="Trocado"), _source_id="abc123"),    # _id do body diferente
    adulterada,                                                # hash não confere
    linha(usuario(10, name="Extra"), _campo_novo="x"),         # campo fora do contrato
])
carregar_e_contar()
display(spark.table(TESTE["quarentena"]).select("motivo", "registro_bruto", "arquivo_origem"))

# COMMAND ----------

# Métricas de cada merge
display(
    spark.sql(f"DESCRIBE HISTORY {TESTE['tabela']}")
    .where("operation = 'MERGE'")
    .select(
        "version",
        F.col("operationMetrics")["numSourceRows"].alias("lidas_no_lote"),
        F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
    )
    .orderBy("version")
)

# COMMAND ----------

# mostrar o que foi gravado
display(
    spark.table(TESTE["tabela"])
    .groupBy("_source_id", "_record_hash")
    .agg(F.count("*").alias("vezes"), F.collect_set("_ingestion_id").alias("execucoes"))
)
display(spark.table(TESTE["tabela"]).limit(10))

# COMMAND ----------

# verificar memória do Auto Loader
for item in sorted(os.listdir(TESTE["checkpoint"])):
    print(item)

# COMMAND ----------

for chave in ("tabela", "quarentena"):
    spark.sql(f"DROP TABLE IF EXISTS {TESTE[chave]}")
shutil.rmtree(TESTE["origem"], ignore_errors=True)
shutil.rmtree(TESTE["checkpoint"], ignore_errors=True)
print("Ambiente de teste removido")
