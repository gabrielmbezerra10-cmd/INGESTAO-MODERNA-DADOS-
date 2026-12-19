# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Reconciliação, qualidade e status
# MAGIC Só define funções. 
# MAGIC Precisa do `02_loader_bronze` carregado antes
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Regras

# COMMAND ----------

def divergencia(lida_origem: int, contabilizada: int) -> float:
    """Fração da origem que não foi contabilizada no destino (0.0 = bate)."""
    if lida_origem == 0:
        return 0.0 if contabilizada == 0 else 1.0
    return abs(lida_origem - contabilizada) / lida_origem


def decidir_status(div: float, limiar: float, quarentena: int, duplicados: int) -> str:
    if div > limiar:
        return "FAILED"
    if div > 0 or quarentena > 0 or duplicados > 0:
        return "PARTIAL"
    return "SUCCESS"


class ReconciliacaoFalhou(Exception):
    """A carga terminou, mas a divergência passou do limiar."""

# COMMAND ----------

# MAGIC %md
# MAGIC ### Leitura e escrita no log

# COMMAND ----------

def tabela_log(cfg: dict, teste: bool = False) -> str:
    prefixo = "teste_" if teste else ""
    return f"{cfg['catalogo']}.{cfg['schemas']['bronze']}.{prefixo}{cfg['tabelas']['log']}"


def _execucao_aberta(log: str, ingestion_id: str):
    """Retorna a única execução aberta no log para a ingestão."""
    linhas = (
        spark.table(log)
        .where(
            (F.col("_ingestion_id") == ingestion_id)
            & F.col("end_time").isNull()
        )
        .limit(2)
        .collect()
    )
    if len(linhas) != 1:
        quantidade = "2 ou mais" if len(linhas) == 2 else "0"

        raise ValueError(
            f"Esperada 1 execução aberta no log para "
            f"{ingestion_id}; encontradas {quantidade}"
        )

    return linhas[0]


def registrar_resultado(log: str, ingestion_id: str, valores: dict) -> None:
    """Completa a linha da execução e a fecha (end_time e duração)."""
    valores = {k: v for k, v in valores.items() if v is not None}
    atribuicoes = ", ".join(f"{coluna} = :{coluna}" for coluna in valores)
    resultado = spark.sql(
        f"""
        UPDATE {log}
        SET {atribuicoes},
            end_time    = current_timestamp(),
            duracao_seg = timestampdiff(MICROSECOND, start_time, current_timestamp()) / 1000000.0
        WHERE _ingestion_id = :ingestion_id AND end_time IS NULL
        """,
        args={**valores, "ingestion_id": ingestion_id},
    ).first()
    if resultado["num_affected_rows"] != 1:
        raise ValueError(f"Log não atualizado para {ingestion_id}: {resultado['num_affected_rows']} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verificações

# COMMAND ----------

def _checagens_qualidade(tabela: str, quarentena: str, ingestion_id: str, lidas: int) -> dict:
    # Duplicidade de _source_id entre as linhas que esta execução gravou
    gravadas = (
        spark.table(tabela)
        .where(F.col("_ingestion_id") == ingestion_id)
        .agg(F.count("*").alias("linhas"), F.countDistinct("_source_id").alias("ids"))
        .first()
    )
    # _source_id nulo nunca chega à Bronze (NOT NULL), o registro fica na quarentena.
    # O texto do motivo é o mesmo de motivo_rejeicao(), no 02_loader_bronze.
    nulos = (
        spark.table(quarentena)
        .where((F.col("_ingestion_id") == ingestion_id) & (F.col("motivo") == "_source_id nulo ou vazio"))
        .count()
    )
    return {
        "qtd_duplicados_lote": gravadas["linhas"] - gravadas["ids"],
        "pct_nulos_source_id": round(100 * nulos / lidas, 4) if lidas else 0.0,
    }


def _divergencia_acumulada(log: str, colecao: str, lida_atual: int, contabilizada_atual: int) -> float:
    """Soma todas as execuções válidas (SUCCESS e PARTIAL) da coleção mais a atual."""
    anteriores = (
        spark.table(log)
        .where((F.col("collection") == colecao) & F.col("status").isin("SUCCESS", "PARTIAL"))
        .agg(
            F.sum("qtd_lida_origem").alias("lida"),
            F.sum(F.col("qtd_gravada_destino") + F.col("qtd_ignorada") + F.col("qtd_quarentena")).alias("contab"),
        )
        .first()
    )
    return divergencia(
        (anteriores["lida"] or 0) + lida_atual,
        (anteriores["contab"] or 0) + contabilizada_atual,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reconciliação de uma execução

# COMMAND ----------

def reconciliar_e_registrar(log: str, ingestion_id: str, colecao: str, metricas: dict,
                            tabela: str, quarentena: str, limiar: float) -> dict:
    execucao = _execucao_aberta(log, ingestion_id)
    lida_origem = execucao["qtd_lida_origem"]
    if lida_origem is None:
        raise ValueError("A extração não registrou qtd_lida_origem no log")

    contabilizada = metricas["qtd_lida_landing"]  # = gravadas + ignoradas + quarentena
    div = divergencia(lida_origem, contabilizada)
    qualidade = _checagens_qualidade(tabela, quarentena, ingestion_id, contabilizada)
    status = decidir_status(div, limiar, metricas["qtd_quarentena"], qualidade["qtd_duplicados_lote"])

    valores = {
        "qtd_gravada_destino": metricas["qtd_gravada_destino"],
        "qtd_ignorada": metricas["qtd_ignorada"],
        "qtd_quarentena": metricas["qtd_quarentena"],
        "divergencia_pct": round(100 * div, 4),
        "divergencia_acumulada_pct": round(100 * _divergencia_acumulada(log, colecao, lida_origem, contabilizada), 4),
        **qualidade,
        "status": status,
        "mensagem_erro": (
            f"Divergência de {div:.2%} acima do limiar de {limiar:.2%}" if status == "FAILED" else None
        ),
    }
    registrar_resultado(log, ingestion_id, valores)

    resultado = {"collection": colecao, "qtd_lida_origem": lida_origem, **valores}
    if status == "FAILED":
        raise ReconciliacaoFalhou(valores["mensagem_erro"])
    return resultado

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ponto de entrada da frente B

# COMMAND ----------

def executar_carga_bronze(cfg: dict, colecao: str, ingestion_id: str, teste: bool = False) -> dict:
    """Landing -> Bronze -> reconciliação -> log fechado. Qualquer erro também fica no log."""
    destino = caminhos(cfg, colecao, teste=teste)
    log = tabela_log(cfg, teste=teste)
    try:
        metricas = carregar_bronze(**destino)
        return reconciliar_e_registrar(
            log, ingestion_id, colecao, metricas,
            destino["tabela"], destino["quarentena"], cfg["qualidade"]["limiar_divergencia"],
        )
    except ReconciliacaoFalhou:
        raise  # já registrada no log
    except Exception as erro:
        registrar_resultado(log, ingestion_id, {
            "status": "FAILED",
            "mensagem_erro": f"{type(erro).__name__}: {erro}"[:1000],
        })
        raise
