# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Laboratório: reconciliação e status
# MAGIC Simula a frente A (linha no log + arquivo na landing) e roda o ponto de entrada da frente B.
# MAGIC Tudo em tabelas de teste, apagadas no fim. 
# MAGIC
# MAGIC Pré-requisito: rodar antes `01_setup_bronze`.

# COMMAND ----------

# MAGIC %run ./02_loader_bronze

# COMMAND ----------

# MAGIC %run ./03_reconciliacao

# COMMAND ----------

# Preparação: Bronze, quarentena e log de teste
import hashlib
import shutil
import uuid
from datetime import datetime, timezone

cfg, _ = carregar_config()
TESTE = caminhos(cfg, "users", teste=True)
REAL = caminhos(cfg, "users")
LOG_TESTE, LOG_REAL = tabela_log(cfg, teste=True), tabela_log(cfg)

shutil.rmtree(TESTE["origem"], ignore_errors=True)
shutil.rmtree(TESTE["checkpoint"], ignore_errors=True)
for teste, real in ((TESTE["tabela"], REAL["tabela"]), (TESTE["quarentena"], REAL["quarentena"]), (LOG_TESTE, LOG_REAL)):
    spark.sql(f"DROP TABLE IF EXISTS {teste}")
    spark.sql(f"CREATE TABLE {teste} LIKE {real}")
os.makedirs(TESTE["origem"])
print("Limiar de divergência:", cfg["qualidade"]["limiar_divergencia"])

# COMMAND ----------

# Simulação da frente A: abre a execução no log e grava o arquivo da landing
def usuario(n: int, **campos) -> dict:
    return {"_id": {"$oid": f"59b99db4cfa9a34dcd7885{n:02x}"}, **campos}


def linha(doc: dict, ingestion_id: str, **mudancas) -> dict:
    body = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    registro = {
        "_source_id": doc["_id"]["$oid"],
        "body": body,
        "_record_hash": hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "_ingestion_id": ingestion_id,
        "_source_path": "mongodb_atlas",
        "_load_type": "full",
    }
    registro.update(mudancas)
    return registro


def simular_extracao(docs: list, qtd_lida_origem: int, estragar: dict | None = None) -> str:
    """docs: documentos lidos; estragar: {posição: mudanças} para criar linhas inválidas."""
    ingestion_id = str(uuid.uuid4())
    spark.sql(
        f"""INSERT INTO {LOG_TESTE} (_ingestion_id, collection, load_type, start_time, qtd_lida_origem)
            VALUES (:id, 'users', 'full', current_timestamp(), :lida)""",
        args={"id": ingestion_id, "lida": qtd_lida_origem},
    )
    if docs:  # sem documentos, a frente A não cria arquivo
        estragar = estragar or {}
        agora = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
        with open(f"{TESTE['origem']}/users_{agora}_{ingestion_id}.jsonl", "w", encoding="utf-8") as f:
            for i, doc in enumerate(docs):
                f.write(json.dumps(linha(doc, ingestion_id, **estragar.get(i, {})), ensure_ascii=False) + "\n")
    return ingestion_id


def rodar_frente_b(ingestion_id: str) -> None:
    try:
        resultado = executar_carga_bronze(cfg, "users", ingestion_id, teste=True)
        print(resultado["status"], resultado)
    except ReconciliacaoFalhou as erro:
        print("FAILED (o Job pararia aqui):", erro)

# COMMAND ----------

# carga normal
rodar_frente_b(simular_extracao([usuario(1, name="Ned"), usuario(2, name="Arya"), usuario(3, name="Bran")], 3))

# COMMAND ----------

# com nada de novo na origem
rodar_frente_b(simular_extracao([], 0))

# COMMAND ----------

# uma das 3 linhas chega sem _source_id
rodar_frente_b(simular_extracao(
    [usuario(4, name="Sansa"), usuario(5, name="Jon"), usuario(6, name="Sem id")], 3,
    estragar={2: {"_source_id": None}},
))

# COMMAND ----------

# onde a origem diz que leu 5, mas só 3 chegaram
rodar_frente_b(simular_extracao([usuario(7, name="Tyrion"), usuario(8, name="Cersei"), usuario(9, name="Jaime")], 5))

# COMMAND ----------

# duas versões do mesmo documento na mesma extração
rodar_frente_b(simular_extracao([usuario(10, name="Hodor"), usuario(10, name="Hodor", email="hodor@winterfell.org")], 2))

# COMMAND ----------

# o log, como a frente A e a frente B o deixaram
display(
    spark.table(LOG_TESTE)
    .select("start_time", "status", "qtd_lida_origem", "qtd_gravada_destino", "qtd_ignorada", "qtd_quarentena",
            "divergencia_pct", "divergencia_acumulada_pct", "pct_nulos_source_id", "qtd_duplicados_lote",
            "duracao_seg", "mensagem_erro")
    .orderBy("start_time")
)

# COMMAND ----------

# Limpeza
for tabela in (TESTE["tabela"], TESTE["quarentena"], LOG_TESTE):
    spark.sql(f"DROP TABLE IF EXISTS {tabela}")
shutil.rmtree(TESTE["origem"], ignore_errors=True)
shutil.rmtree(TESTE["checkpoint"], ignore_errors=True)
print("Ambiente de teste removido")
