# Contrato entre as frentes A (origem e controle) e B (Bronze e qualidade)

> Aprovado pelos dois. Mudanças só por Pull Request.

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

## 2. Arquivo da landing (A escreve, B lê)

- Caminho: `<colecao>/<colecao>_<yyyymmddTHHMMSS>_<ingestion_id>.jsonl` (horário UTC)
- Formato: JSON Lines, UTF-8, um documento por linha
- Um arquivo por coleção por execução, copiado para o Volume só depois de completo
- Zero documentos lidos: nenhum arquivo é criado

Campos de cada linha:

| Campo | Tipo | Conteúdo |
|---|---|---|
| `_source_id` | string | `_id` do MongoDB convertido para texto |
| `body` | string | documento inteiro em Extended JSON (relaxed), sem os campos de `excluir_campos` |
| `_record_hash` | string | SHA-256 do documento serializado com as chaves ordenadas |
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
- Linha ilegível ou sem `_source_id` vai para a quarentena

## 4. Log: uma linha por coleção por execução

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
| `end_time` | timestamp | A, no fechamento |
| `duracao_seg` | double | A, no fechamento |
| `status` | string | B (`SUCCESS`, `PARTIAL`, `FAILED`) |
| `mensagem_erro` | string | quem falhou |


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

## 6. Regras

- **Watermark:** vale a `watermark_final` da última execução `SUCCESS` da coleção. Filtro `>` (estritamente maior).
  Sem execução anterior, lê tudo, sem filtro. Sem novidades, `watermark_final = watermark_inicial`.
- **Reconciliação:** `divergencia = |lida - (gravada + ignorada + quarentena)| / lida` (zero se `lida = 0`)

| Situação | Status |
|---|---|
| divergência = 0 e quarentena = 0 | `SUCCESS` |
| divergência até 1%, ou quarentena > 0 | `PARTIAL` |
| divergência acima de 1%, ou exceção | `FAILED` |

## 7. Responsáveis

| Frente | Nome |
|---|---|
| A: origem e controle | Gabriel Maia |
| B: Bronze e qualidade | Caio Viana |
