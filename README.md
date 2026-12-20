# Ingestão moderna do `sample_mflix`: MongoDB Atlas → Databricks (Bronze)

Trabalho final da disciplina **Ingestão Moderna de Dados**.
Pipeline genérico e parametrizado que lê as 6 coleções do MongoDB `sample_mflix` e as grava na camada
**Bronze** em Delta Lake, com carga full e incremental, idempotência, rastreabilidade, quarentena e
reconciliação a cada execução.

| | |
|---|---|
| Arquitetura e diagramas | [`docs/ARQUITETURA.md`](docs/ARQUITETURA.md) |
| Contrato entre extração e Bronze | [`docs/CONTRATO.md`](docs/CONTRATO.md) |
| Evidências das 3 execuções | [`docs/evidencias/`](docs/evidencias/) |
| Quem fez o quê | [`CONTRIBUICOES.md`](CONTRIBUICOES.md) |

---

## 1. Visão geral

```
MongoDB Atlas ──(ingestion_job)──► Landing (Volume, JSON Lines) ──(bronze_job: Auto Loader)──► Bronze (Delta)
                                                                                          ├──► quarantine_records
                                         control_ingestion_log ◄──── abre (A) ─── fecha (B) ┘
```

```mermaid
flowchart LR
    subgraph ORIGEM
        M[("MongoDB Atlas<br/>sample_mflix")]
    end
 
    subgraph DATABRICKS["Databricks — Unity Catalog (trabalho_mflix)"]
        direction TB
        L["Landing Volume<br/>(arquivos .jsonl)"]
        A["Auto Loader<br/>availableNow, chamado pelo Job"]
        B[("Bronze<br/>(Delta — append only)")]
        Q[("quarantine_records")]
        C[("control_ingestion_log")]
        L --> A --> B
        A --> Q
        A --> C
    end
 
    M -->|"extração<br/>(jobs/ingestion_job)"| L
    M -.->|"a extração abre a<br/>execução no log"| C
```

- **Frente A, extração e controle:** lê o MongoDB em lotes, grava um arquivo `.jsonl` por coleção e
  execução na landing e abre a linha da execução no log.
- **Frente B, Bronze e qualidade:** lê a landing com Auto Loader, valida cada linha, grava os válidos na
  Bronze e os inválidos na quarentena, reconcilia e fecha a linha do log com o status.
- **Orquestração:** o Job `mflix_pipeline` cria a estrutura e, para cada coleção da config, roda o Job
  `mflix_colecao` (extração → Bronze).

A landing separa as duas frentes: cada uma pôde ser desenvolvida e testada sem esperar a outra, e o
formato de cada linha está fixado no [contrato](docs/CONTRATO.md).

## 2. Estrutura do repositório

```
config/
  collections.json          parâmetros por coleção (modo de carga, watermark, campos excluídos, lote)
  pipeline_config.yaml      catálogo, schemas, volumes, tabelas, secret e limiar de divergência
jobs/
  ingestion_job             tarefa A: extração de uma coleção para a landing
  bronze_job                tarefa B: landing → Bronze → reconciliação → log
  mflix_pipeline.yaml       Job principal (setup + For each das coleções)
  mflix_colecao.yaml        Job de uma coleção (extracao → bronze)
notebooks/
  00_setup_secrets          cria o secret com a URI do MongoDB (rodar uma vez)
  01_config … 04_control    funções da frente A (config, extração, landing, log)
  05_unit_tests             testes unitários da frente A
  06_reset_ambiente         zera Bronze, log, landing e checkpoints (com confirmação)
  07_setup_bronze           cria catálogo, schemas, volumes e tabelas (idempotente)
  08_loader_bronze          funções da frente B: Auto Loader, validação, MERGE, quarentena
  09_reconciliacao          funções da frente B: reconciliação, checagens, status, log
  10_test_bronze_notebook   laboratório: schema drift e quarentena (ambiente isolado)
  11_new_test_bronze_notebook  laboratório: reconciliação e status (ambiente isolado)
docs/
  ARQUITETURA.md  CONTRATO.md  SAMPLE_MFLIX.md  evidencias/
```

Notebooks de funções só definem funções e são carregados com `%run` por quem os usa (jobs, testes e
laboratórios). Eles não instalam bibliotecas nem chamam outros notebooks.

## 3. Como executar do zero

**Pré-requisitos**
1. MongoDB Atlas (cluster M0) com o dataset `sample_mflix` carregado, um usuário **somente leitura**
   e acesso de rede liberado para o Databricks.
2. Workspace Databricks (usamos o Free Edition, serverless) com Unity Catalog.
3. Este repositório clonado como pasta Git no workspace.

**Passos**
1. Rode `notebooks/00_setup_secrets` e informe a URI quando pedido. Ela vai para o scope `mflix`,
   chave `mongo-uri`, e nunca aparece no código.
2. Crie os dois Jobs a partir de `jobs/mflix_colecao.yaml` e `jobs/mflix_pipeline.yaml`. Ajuste os
   caminhos dos notebooks, o `job_id` do Job filho e o e-mail de notificação para o seu workspace.
3. Rode o Job `mflix_pipeline`. A tarefa `setup` cria toda a estrutura (`07_setup_bronze`) e publica a
   lista de coleções; em seguida, as 6 coleções são processadas uma por vez.
4. Para uma coleção isolada, rode o Job `mflix_colecao` com o parâmetro `collection`.

**Outros notebooks**
- Testes: `notebooks/05_unit_tests` (use *Run all*).
- Laboratórios: `notebooks/10_…` e `notebooks/11_…`. Criam tabelas `teste_*` e apagam tudo no fim.
- Recomeçar do zero: `notebooks/06_reset_ambiente` (exige digitar `APAGAR`).

## 4. Decisões técnicas por requisito

### R1. Pipeline genérico e parametrizado
- Um único código para as 6 coleções. O que muda entre elas está em `config/collections.json`
  (modo de carga, campo e tipo de watermark, campos excluídos, tamanho do lote).
- Nomes de catálogo, schemas, volumes, tabelas, secret e limiar ficam em `config/pipeline_config.yaml`.
- As tabelas Bronze são criadas por uma única função DDL aplicada a cada coleção da config.
- Extract, load e controle estão em notebooks separados.
- A lista de coleções do Job vem da config (publicada pela tarefa `setup`): uma coleção nova na config
  entra no Job sem nenhuma outra alteração.

### R2. Boas práticas de uso de recursos
| Prática | Onde | Por quê |
|---|---|---|
| Leitura em lotes (`batch_size` por coleção) | `02_extractor` | Memória constante, independente do tamanho da coleção |
| Paginação por `_id` (`_id > último`) | `02_extractor` | Evita `skip`, que fica mais lento a cada página |
| *Projection* excluindo campos | `02_extractor` | `password`, `jwt` e `plot_embedding` nem saem do MongoDB (os embeddings somam ~42 MB) |
| *Retry* com *backoff* exponencial (3 tentativas) | `02_extractor` (`tenacity`) | Falhas de rede transitórias (`AutoReconnect`, `NetworkTimeout`) não derrubam a carga |
| Timeout de conexão e cursor em `with` | `ingestion_job`, `02_extractor` | Falha rápida e cursores sempre fechados |
| Arquivo escrito em pasta temporária e copiado completo | `03_landing` | A landing nunca tem arquivo pela metade |
| Nenhum arquivo quando nada foi lido | `03_landing` | Sem arquivos vazios para processar |
| Auto Loader com checkpoint | `08_loader_bronze` | Só os arquivos novos são lidos, sem listar tudo de novo |
| `trigger(availableNow=True)` | `08_loader_bronze` | Processa o pendente e para: custo só durante a execução |
| Métricas pelo histórico do Delta | `08_loader_bronze` | Contagens sem varrer a tabela (`numSourceRows`, `numTargetRowsInserted`) |
| Sem `collect()`/`toPandas()` em dados | todo o projeto | Único `collect()` é limitado a 2 linhas, para validar que existe exatamente uma execução aberta |
| Coleções uma por vez no Job | `mflix_pipeline` | Todas atualizam o mesmo log; o Free Edition limita a 5 tarefas simultâneas |

### R3. Carga full e incremental, idempotência
- **Full:** `users`, `theaters`, `sessions` e `embedded_movies` são relidas inteiras a cada execução.
- **Incremental:** `comments` (campo `date`, ISODate) e `movies` (campo `lastupdated`, string).
- **Watermark:** a `watermark_final` da última execução elegível, com filtro `>` (estritamente maior).
  Elegível é `SUCCESS`, ou `PARTIAL` cuja contagem fecha
  (`lida = gravada + ignorada + quarentena`). `FAILED` e execuções não encerradas nunca avançam a
  watermark. Antes de extrair, a frente A confere se há valores do campo com tipo diferente do esperado.
- **Idempotência:** `MERGE` somente com `INSERT`, pela chave `_source_id` + `_record_hash`.
  - Rodar de novo não duplica; um documento alterado na origem entra como **nova versão**.
  - Cópias idênticas no mesmo lote são removidas antes do `MERGE`.
  - Se o checkpoint se perder e o Auto Loader reler tudo, nada duplica (testado no laboratório).
  - Dentro do `foreachBatch`, um lote reprocessado após falha também não duplica.

| Alternativa | Por que não |
|---|---|
| Append e deduplicar na leitura | Bronze suja; toda consulta teria de lembrar de deduplicar |
| `MERGE` com `UPDATE` (upsert) | Altera linhas: viola o append-only e apaga o histórico |
| Sobrescrever a partição | Apaga dados; viola o append-only |

### R4. Colunas de rastreabilidade
| Coluna | Preenchida por | Conteúdo |
|---|---|---|
| `_source_id` | A | `_id` do MongoDB em texto |
| `_record_hash` | A | SHA-256 do `body`, gerado com as chaves ordenadas (o mesmo documento gera sempre o mesmo hash) |
| `_ingestion_id` | A | UUID da execução, o mesmo do log |
| `_source_path` | A | `mongodb_atlas` |
| `_load_type` | A | `full` ou `incremental` |
| `_ingestion_timestamp` | B | Momento da gravação, em UTC |
| `_ingestion_date` | B | Data da gravação (partição) |

### R5. Tabela de controle
`trabalho_mflix.bronze.control_ingestion_log`: uma linha por coleção por execução.
A frente A abre a linha (`start_log`) e registra a extração; a frente B completa as contagens, as
checagens de qualidade e o status, e fecha a linha (`end_time`, `duracao_seg`). Se a extração falhar, a
frente A marca `FAILED` com a mensagem do erro (com a URI do MongoDB mascarada) e fecha a linha.
Além das colunas pedidas, o log tem `qtd_ignorada`, `qtd_quarentena` e 4 colunas de qualidade (R8).

### R6. Camada Bronze
- **Fiel à origem:** o documento inteiro fica em `body`, em Extended JSON, como veio do MongoDB.
  Nenhum campo é convertido ou descartado, com três exceções deliberadas: `users.password`,
  `sessions.jwt` (dados sensíveis) e `embedded_movies.plot_embedding` (volume, sem uso analítico),
  como recomenda o `SAMPLE_MFLIX.md`.
- **Append-only garantido pelo Delta:** `delta.appendOnly = true` faz o próprio Delta recusar `UPDATE`
  e `DELETE`. O log não é append-only, porque é atualizado ao fim de cada execução.
- **Particionamento por `_ingestion_date`:** atende ao requisito e gera uma partição por dia de carga.
  Ressalva: o Databricks recomenda não particionar tabelas abaixo de 1 TB; em produção, com este volume,
  usaríamos *liquid clustering* ou nenhuma partição. Particionar por `_source_id` criaria milhares de
  arquivos minúsculos.
- **Nomes:** `trabalho_mflix.bronze.<colecao>`; colunas de controle com prefixo `_`.

### R7. Schema drift e registros inválidos
**Drift dentro dos documentos** (campo novo, campo ausente, tipo divergente): não afeta a Bronze, porque
o documento fica inteiro como texto em `body`.

| | `mergeSchema` (uma coluna por campo) | **Documento como JSON (escolhido)** |
|---|---|---|
| Campo novo | A tabela ganha coluna | Nada muda |
| Tipo divergente (`age: "10"` e `age: 10`) | Conflito ou conversão forçada | Valor guardado como veio |
| Fidelidade à origem | Parcial | Total |
| Consulta | Direta | Exige extrair do JSON |

**Impacto na Silver:** a extração dos campos (`from_json` com schema explícito, ou o tipo `VARIANT`) e as
regras de tipo ficam na Silver, num único lugar. Exemplo: datas anteriores a 1970 chegam como
`{"$date": {"$numberLong": ...}}` e precisam ser convertidas lá.

**Linhas que quebram o contrato** vão para `quarantine_records`, com o texto original, o motivo e o
arquivo de origem. Regras, na ordem: JSON inválido (`_corrupt_record`); `_source_id` nulo ou vazio;
`body` nulo ou sem `_id`; `_id` do body diferente de `_source_id`; `_record_hash` nulo ou diferente de
`sha2(body, 256)` (verificação de integridade); coluna de controle nula; campo fora do contrato
(`_rescued_data`). Os válidos do mesmo lote seguem para a Bronze, e a quarentena também é idempotente.

### R8. Reconciliação e qualidade
Ao fim de cada execução, gravadas no log:

| Checagem | Coluna | Cálculo |
|---|---|---|
| Origem × destino, por execução | `divergencia_pct` | `abs(lida − (gravada + ignorada + quarentena)) / lida` |
| Origem × destino, acumulada | `divergencia_acumulada_pct` | A mesma conta, somando as execuções `SUCCESS` e `PARTIAL` da coleção |
| Nulos na chave | `pct_nulos_source_id` | Linhas da execução enviadas à quarentena por `_source_id` nulo (na Bronze é sempre 0, por `NOT NULL`) |
| Duplicidade no lote | `qtd_duplicados_lote` | Linhas gravadas na execução − `_source_id` distintos |

**Limiar:** 1% (`qualidade.limiar_divergencia` em `config/pipeline_config.yaml`).

| Situação | Status |
|---|---|
| Divergência 0, sem quarentena e sem duplicados | `SUCCESS` |
| Divergência até o limiar, ou quarentena, ou duplicados | `PARTIAL` |
| Divergência acima do limiar, ou exceção | `FAILED`, e a tarefa do Job falha |

`FAILED` não desfaz a carga: os dados gravados ficam na Bronze, e a idempotência torna o reprocessamento
seguro.

## 5. Orquestração

| Job | Tarefas |
|---|---|
| `mflix_pipeline` | `setup` (`07_setup_bronze`, publica a lista de coleções) → `colecoes` (For each, concorrência 1, roda `mflix_colecao` para cada coleção) |
| `mflix_colecao` | `extracao` (`ingestion_job`, 2 retentativas) → `bronze` (`bronze_job`, sem retentativa) |

- **Passagem de dados entre tarefas:** `dbutils.jobs.taskValues` (`ingestion_result` com o
  `_ingestion_id` e a coleção).
- **Retentativa só na extração:** falhas de rede costumam ser transitórias, e cada tentativa abre uma
  nova execução no log. A tarefa `bronze` registra a falha e fecha a linha; repetir não ajudaria.
- **Agendamento:** diário, mantido pausado fora do período de testes.
- **Notificação:** e-mail em caso de falha.

## 6. Evidências

Prints e saída completa do log (CSV) em [`docs/evidencias/`](docs/evidencias/).

**Execução 1, carga full inicial:** as 6 coleções com `SUCCESS` e divergência 0.

| Coleção | Modo | Lidos | Gravados |
|---|---|---|---|
| movies | incremental | 21.349 | 21.349 |
| comments | incremental | 41.079 | 41.079 |
| users | full | 185 | 185 |
| theaters | full | 1.564 | 1.564 |
| sessions | full | 1 | 1 |
| embedded_movies | full | 3.483 | 3.483 |

As contagens são as do dataset atual no Atlas. O `SAMPLE_MFLIX.md` cita volumes aproximados (por exemplo,
~50.000 comentários).

**Execução 2, incremental sem novidades:** `movies` e `comments` com `qtd_lida_origem = 0`,
`SUCCESS` e watermark inalterada. As coleções full foram relidas inteiras e **nenhuma linha foi gravada**:
tudo caiu em `qtd_ignorada` (ex.: users 185 lidos, 0 gravados, 185 ignorados). É a idempotência
funcionando numa carga real.

**Execução 3, incremental com dados novos:** comentários inseridos no Atlas com `date` posterior à
watermark; só eles são lidos e gravados, e a Bronze não tem duplicatas (consulta de duplicidade no print).

## 7. Bônus

| Bônus | Pts | Onde |
|---|---|---|
| Ingestão orientada a arquivos | +5 | Landing em Volume + Auto Loader com checkpoint (`08_loader_bronze`). Usamos **schema fixo** em vez de inferência: o contrato define as 6 colunas e o documento vai inteiro em `body`, então inferir não acrescentaria nada e abriria espaço para variação entre arquivos |
| Orquestração | +4 | `jobs/mflix_pipeline.yaml` e `jobs/mflix_colecao.yaml`: dependências, agendamento, retentativa e notificação |
| Data contract | +3 | [`docs/CONTRATO.md`](docs/CONTRATO.md) + validação automática de cada linha a cada execução (R7) |
| Testes automatizados | +3 | `notebooks/05_unit_tests`: projeção, filtros e watermark, hash (estabilidade, mudança e ordem das chaves) e estrutura da landing |

## 8. Limitações conhecidas
- Cópias idênticas de um documento no **mesmo lote** são unidas antes do `MERGE` e não entram na contagem
  de lidas. Só acontece se a mesma coleção for extraída duas vezes antes de uma carga.
- Num reprocessamento, `qtd_quarentena` conta só as linhas **novas** na quarentena.
- O `MERGE` compara o lote com a tabela inteira: instantâneo neste volume, mas exigiria restringir a
  comparação em tabelas muito grandes.
- Coleções full são relidas inteiras a cada execução (o `MERGE` descarta o que já existe).
- A watermark de `movies` é texto e é comparada em ordem alfabética, o que funciona porque o formato é
  sempre `AAAA-MM-DD HH:MM:SS`.
- Os YAMLs dos Jobs apontam para a pasta do workspace de um integrante; ao reproduzir, ajuste os
  caminhos ou use o repositório Git como origem das tarefas.
- Os laboratórios usam tabelas `teste_*` no mesmo schema; o reset do ambiente as remove.

## 9. Segurança
- A URI do MongoDB só existe no secret `mflix/mongo-uri`; o notebook `00_setup_secrets` a pede sem
  exibi-la, e mensagens de erro gravadas no log têm a URI mascarada.
- O usuário do MongoDB tem permissão somente de leitura.
- Campos sensíveis (`password`, `jwt`) são excluídos já na consulta ao MongoDB.
- Os arquivos em `code-samples/` vieram do repositório original da disciplina e não são usados pelo
  pipeline.
