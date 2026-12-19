# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Laboratório de testes
# MAGIC Pasta, checkpoint e tabela são apagados no fim

# COMMAND ----------

# MAGIC %run ./02_loader_bronze

# COMMAND ----------

# Preparação: ambiente de teste limpo
import hashlib
import shutil
import uuid
from datetime import datetime, timezone

cfg, _ = carregar_config()
TESTE = caminhos(cfg, "users", teste=True)
REAL = caminhos(cfg, "users")

shutil.rmtree(TESTE["origem"], ignore_errors=True)
shutil.rmtree(TESTE["checkpoint"], ignore_errors=True)
spark.sql(f"DROP TABLE IF EXISTS {TESTE['tabela']}")
spark.sql(f"CREATE TABLE {TESTE['tabela']} LIKE {REAL['tabela']}")  # mesma estrutura da Bronze real
os.makedirs(TESTE["origem"])
print(TESTE)

# COMMAND ----------

# Gerador de arquivos no formato do contrato
USERS = [
    {"_id": {"$oid": "59b99db4cfa9a34dcd7885b6"}, "name": "Ned Stark", "email": "ned.stark@email.com"},
    {"_id": {"$oid": "59b99db4cfa9a34dcd7885b7"}, "name": "Robert Baratheon", "email": "robert.baratheon@email.com"},
    {"_id": {"$oid": "59b99db5cfa9a34dcd7885b8"}, "name": "Jaime Lannister", "email": "jaime.lanister@email.com"},
]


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


def contar() -> int:
    return spark.table(TESTE["tabela"]).count()

# COMMAND ----------

# Primeira carga full (3 usuários)
print(gravar_arquivo(USERS))
print(carregar_bronze(**TESTE))
print("Linhas na tabela:", contar())

# COMMAND ----------

# rodar de novo, sem gerar arquivo novo
print(carregar_bronze(**TESTE))
print("Linhas na tabela:", contar())

# COMMAND ----------

# segunda carga full, com os mesmos 3 usuários em um arquivo novo
print(gravar_arquivo(USERS))
print(carregar_bronze(**TESTE))
print("Linhas na tabela:", contar())

# COMMAND ----------

# mostrar o que foi gravado
display(
    spark.table(TESTE["tabela"])
    .groupBy("_source_id", "_record_hash")
    .agg(F.count("*").alias("vezes"), F.collect_set("_ingestion_id").alias("execucoes"))
)
display(spark.table(TESTE["tabela"]).limit(3))

# COMMAND ----------

# verificar memória do Auto Loader
for item in sorted(os.listdir(TESTE["checkpoint"])):
    print(item)

# COMMAND ----------

# Limpeza
spark.sql(f"DROP TABLE IF EXISTS {TESTE['tabela']}")
shutil.rmtree(TESTE["origem"], ignore_errors=True)
shutil.rmtree(TESTE["checkpoint"], ignore_errors=True)
print("Ambiente de teste removido")
