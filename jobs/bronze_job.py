# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # bronze_job
# MAGIC Recebe a entrega da tarefa de extração (`ingestion_job`), carrega a landing na Bronze,
# MAGIC reconcilia e fecha a linha do log.

# COMMAND ----------

# MAGIC %run ../notebooks/08_loader_bronze

# COMMAND ----------

# MAGIC %run ../notebooks/09_reconciliacao

# COMMAND ----------

dbutils.widgets.text("tarefa_extracao", "extracao", "Nome da tarefa de extração no Job")
dbutils.widgets.text("ingestion_id", "", "Só fora do Job: _ingestion_id da execução")

# COMMAND ----------

cfg, _ = carregar_config()
ingestion_id = dbutils.widgets.get("ingestion_id").strip()

if ingestion_id:
    # Execução manual: a coleção vem da linha aberta
    colecao = _execucao_aberta(tabela_log(cfg), ingestion_id)["collection"]
else:
    # Dentro do Job: o que a tarefa de extração publicou
    handoff = dbutils.jobs.taskValues.get(
        taskKey=dbutils.widgets.get("tarefa_extracao"),
        key="ingestion_result",
        debugValue={},  # valor devolvido fora de um Job; não pode ser None
    )
    if not handoff:
        raise ValueError("Sem handoff da extração: rode dentro do Job ou preencha o widget ingestion_id")
    ingestion_id, colecao = handoff["_ingestion_id"], handoff["collection"]

print(f"Coleção: {colecao} | execução: {ingestion_id}")

# COMMAND ----------

# Landing -> Bronze -> reconciliação -> log fechado
resultado = executar_carga_bronze(cfg, colecao, ingestion_id)
print(resultado)

dbutils.jobs.taskValues.set(key="bronze_result", value=resultado)
