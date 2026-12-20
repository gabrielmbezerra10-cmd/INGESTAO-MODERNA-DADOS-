# Contrato entre as frentes A (origem e controle) e B (Bronze e qualidade)

> Aprovado pelos dois. Mudanças só por Pull Request.
>
> **Versão 2** (B5): watermark também com `PARTIAL`, fechamento do log pela frente B,
> 4 colunas de qualidade no log e regra de duplicidade no status. Detalhes na seção 9.

## 1. Nomes

| Item | Valor |
|---|---|
| Catálogo | `trabalho_mflix` |
| Schemas | `landing`, `bronze` |
| Volume da landing | `/Volumes/trabalho_mflix/landing/mflix/` |
| Volume de checkpoints (uso da frente B) | `/Volumes/trabalho_mflix/bronze/checkpoints/` |
| Tabelas Bronze | `trabalho_mflix.bronze.<colecao>` |
| Log | `trabalho_mflix.bronze.control_ingestion_log` |
| Quarentena | `trabalho_mflix.bronze.quarantine_records` |
| Secret | scope `mflix`, key `mongo-uri` |

A criação de catálogo, schemas, volumes e tabelas fica só no `notebooks/07_setup_bronze`.

## 2. Arquivo da landing (A escreve, B lê)

- Caminho: `<colecao>/<colecao>_<yyyymmddTHHMMSS>_<ingestion_id>.jsonl` (horário UTC)
- Formato: JSON Lines, UTF-8, um documento por linha
- Um arquivo por coleção por execução, copiado para o Volume só depois de completo
- Zero documentos lidos: nenhum arquivo é criado
- Todas as linhas de um arquivo têm o mesmo `_ingestion_id`, o da execução aberta no log

Campos de cada linha:

| Campo | Tipo | Conteúdo |
|---|---|---|
| `_source_id` | string | `_id` do MongoDB convertido para texto |
| `body` | string | documento inteiro em Extended JSON (relaxed), sem os campos de `excluir_campos` |
| `_record_hash` | string | SHA-256 do texto de `body` (UTF-8, gerado com as chaves ordenadas); a B confere com `sha2(body, 256)` |
| `_ingestion_id` | string | UUID da execução |
| `_source_path` | string | `mongodb_atlas` |
| `_load_type` | string | `full` ou `incremental` |

Atenção: no Extended JSON relaxed, datas a partir de 1970 saem como `{"$date": "2012-01-01T00:00:00Z"}`,
mas as anteriores saem como `{"$date": {"$numberLong": "-2114380800000"}}`. Vários filmes caem no segundo caso.
A Bronze guarda como veio; a conversão fica para a Silver.

## 3. Tabela Bronze

Os seis campos acima, mais:

| Coluna | Tipo | Quem preenche |
|---|---|---|
| `_ingestion_timestamp` | timestamp (UTC) | B, na gravação |
| `_ingestion_date` | date (partição) | B, na gravação |

- Idempotência: `MERGE` somente com `WHEN NOT MATCHED THEN INSERT`, pela chave `_source_id` + `_record_hash`
- Documento alterado na origem vira uma nova linha (nova versão); nada é atualizado nem apagado
- Linha que quebra o contrato vai para a quarentena, com o motivo (seção 5)

## 4. Log: uma linha por coleção por execução

A A abre a linha e registra a extração; a B completa e fecha.

| Coluna | Tipo | Fornecida por |
|---|---|---|
| `_ingestion_id` | string | A |
| `collection` | string | A |
| `load_type` | string | A |
| `watermark_inicial` | string | A |
| `watermark_final` | string | A |
| `qtd_lida_origem` | bigint | A |
| `qtd_gravada_destino` | bigint | B |
| `qtd_ignorada` | bigint | B (já existia na Bronze) |
| `qtd_quarentena` | bigint | B |
| `start_time` | timestamp | A |
| `end_time` | timestamp | B, no fechamento (A, se a extração falhar) |
| `duracao_seg` | double | B, no fechamento (A, se a extração falhar) |
| `status` | string | NULL durante a execução; depois `SUCCESS`, `PARTIAL` ou `FAILED` |
| `mensagem_erro` | string | quem falhou |
| `divergencia_pct` | double | B: origem × destino nesta execução, em % |
| `divergencia_acumulada_pct` | double | B: o mesmo, somando as execuções válidas da coleção |
| `pct_nulos_source_id` | double | B: linhas sem `_source_id`, em % |
| `qtd_duplicados_lote` | bigint | B: `_source_id` repetido entre as linhas gravadas |


## 5. Quarentena

| Coluna | Tipo | Conteúdo |
|---|---|---|
| `collection` | string | coleção de origem |
| `registro_bruto` | string | linha original, sem alteração |
| `motivo` | string | por que foi rejeitada |
| `arquivo_origem` | string | arquivo da landing |
| `_ingestion_id` | string | UUID da execução, se for possível ler |
| `_ingestion_timestamp` | timestamp (UTC) | momento da gravação |
| `_ingestion_date` | date (partição) | data da gravação |

Motivos, na ordem em que são testados: linha não é JSON válido; `_source_id` nulo ou vazio; `body` nulo;
`body` não é JSON ou não tem `_id`; `_id` do body difere de `_source_id`; `_record_hash` nulo;
`_record_hash` não confere com o body; coluna de controle nula; campos fora do contrato.

## 6. Regras

- **Watermark:** será utilizada a `watermark_final` da última execução encerrada da coleção com status `SUCCESS` ou `PARTIAL`, sendo que, para execuções com status `PARTIAL`, a quantidade de documentos lidos na origem deverá ser exatamente igual à soma dos documentos gravados no destino, ignorados por idempotência e persistidos na quarentena (`qtd_lida_origem = qtd_gravada_destino + qtd_ignorada + qtd_quarentena`). Execuções com status `FAILED`, não finalizadas ou com status `PARTIAL` que apresentem divergência na reconciliação não deverão avançar a watermark. O filtro incremental utilizará o operador `>` (estritamente maior). Caso não exista uma execução elegível anterior com watermark válida, será realizada uma carga inicial completa, sem filtro. Quando não houver novos documentos, a `watermark_final` permanecerá igual à `watermark_inicial`.
- **Reconciliação:** `divergencia = |lida - (gravada + ignorada + quarentena)| / lida`
  (com `lida = 0`: zero se nada chegou; 100% se algo chegou)
- **Acumulada:** a mesma fórmula, somando as execuções `SUCCESS` e `PARTIAL` da coleção mais a atual
- **Limiar:** `qualidade.limiar_divergencia` no `config/pipeline_config.yaml` (hoje 1%)

| Situação | Status |
|---|---|
| divergência = 0, quarentena = 0 e nenhum duplicado no lote | `SUCCESS` |
| divergência até o limiar, ou quarentena > 0, ou duplicado no lote | `PARTIAL` |
| divergência acima do limiar, ou exceção | `FAILED` (a tarefa do Job falha) |

`FAILED` não desfaz a carga: o que foi gravado fica na Bronze, e a idempotência garante que reprocessar é seguro.

## 7. Fluxo de uma execução

1. A: `start_log` abre a linha (`status` NULL)
2. A: extrai, grava o arquivo na landing e registra `qtd_lida_origem` e `watermark_final`
3. A: passa o `_ingestion_id` adiante (`taskValues`)
4. B: `executar_carga_bronze(cfg, colecao, ingestion_id)` carrega, reconcilia e fecha a linha
5. Falha na extração: a A marca `FAILED` e fecha; a B não roda

## 8. Responsáveis

| Frente | Nome |
|---|---|
| A: origem e controle | Gabriel Maia |
| B: Bronze e qualidade | Caio Viana |


## 9. Histórico

| Versão | Mudanças |
|---|---|
| 1 | Versão inicial |
| 2 | Watermark com `SUCCESS` ou `PARTIAL`; fechamento do log pela B; 4 colunas de qualidade no log; duplicidade no lote gera `PARTIAL`; lista de motivos da quarentena; fluxo de uma execução; DDL só no `01_setup_bronze` |