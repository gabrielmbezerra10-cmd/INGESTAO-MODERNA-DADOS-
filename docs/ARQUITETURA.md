# Arquitetura — Ingestão sample_mflix
 
> Arquitetura **real** da solução: extração do MongoDB Atlas para uma landing em arquivos e carga
> na Bronze com Auto Loader, orquestradas por Jobs do Databricks.
> Decisões por requisito (R1 a R8) no [README](../README.md); formato exato dos dados no [contrato](CONTRATO.md).
 
---
 
## Fluxo esperado
 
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
 
---
 
## Camadas
 
### Landing
- Volume no Unity Catalog: `trabalho_mflix.landing.mflix`
- Arquivos depositados pelo job de extração (`jobs/ingestion_job`)
- Um arquivo por coleção por execução; nenhum arquivo quando a extração não lê documentos
- Nomenclatura: `<collection>/<collection>_<yyyymmddTHHMMSS>_<ingestion_id>.jsonl` (horário UTC)
- Cada arquivo é escrito numa pasta temporária e copiado para o Volume só depois de completo
- Cada linha: `_source_id`, `body` (documento em Extended JSON), `_record_hash`, `_ingestion_id`,
  `_source_path`, `_load_type`
- Checkpoints do Auto Loader em outro Volume: `trabalho_mflix.bronze.checkpoints/<collection>`
 
### Bronze
- Tabela Delta registrada no Unity Catalog: `trabalho_mflix.bronze.<collection>` (6 tabelas, mesma estrutura)
- Append-only — sem transformação de negócio; garantido pela propriedade `delta.appendOnly = true`
- Particionada por `_ingestion_date`
- Colunas de rastreabilidade obrigatórias (R4 do enunciado): `_source_id`, `_ingestion_timestamp`,
  `_ingestion_date`, `_ingestion_id`, `_source_path`, `_load_type`, além de `_record_hash`
- O documento inteiro fica na coluna `body`, como veio da origem
- Linhas que quebram o contrato vão para `trabalho_mflix.bronze.quarantine_records`, com o texto
  original, o motivo e o arquivo de origem
 
### Control
- Tabela `trabalho_mflix.bronze.control_ingestion_log`
- Uma linha por execução por coleção
- Aberta pela extração (`start_log`: coleção, modo, watermark inicial, início) e completada pela extração
  (`qtd_lida_origem`, watermark final)
- Fechada pela carga da Bronze: gravados, ignorados, quarentena, divergência por execução e acumulada,
  % de nulos em `_source_id`, duplicados no lote, status, fim e duração
- É também a fonte da watermark da próxima carga incremental
 
---
 
## Decisões técnicas (preencha)
 
**Formato dos arquivos na landing:**

```
Decisão: JSON Lines (.jsonl), UTF-8, uma linha por documento. Cada linha traz o documento inteiro como
texto em Extended JSON relaxed (campo body) e as colunas de controle preenchidas na extração.
 
Justificativa: o MongoDB produz documentos aninhados e heterogêneos, que o JSON representa sem perda
(Parquet ou CSV exigiriam um schema fixo antes da gravação). O Extended JSON preserva os tipos BSON
(ObjectId, datas). Uma linha por documento permite ler o arquivo em paralelo e gravar em streaming,
sem montar a coleção inteira na memória. O body como texto mantém o schema da landing fixo, mesmo
com schema drift na origem.
```
 
**Trigger do job Bronze:**

```
Decisão: scheduled. O Job mflix_pipeline roda diariamente; em cada coleção, a tarefa bronze roda logo
depois da tarefa de extração (dependência no Job mflix_colecao). O Auto Loader usa
trigger(availableNow=True): processa os arquivos pendentes e para.
 
Justificativa: a carga da Bronze precisa do _ingestion_id da extração para reconciliar e fechar a
linha do log, recebido pela tarefa anterior (taskValues); com file_arrived, a Bronze rodaria num Job
separado, sem esse vínculo. A dependência no mesmo Job garante a ordem e permite que uma falha na
extração impeça a carga. O availableNow dá custo só durante a execução (o modo continuous manteria
recursos ligados o tempo todo) e é o modo de streaming adequado ao serverless.
```
 
**Estratégia de idempotência na Bronze:**

```
Decisão: três camadas. (1) Checkpoint do Auto Loader: cada arquivo é processado uma vez.
(2) dropDuplicates por (_source_id, _record_hash) dentro do lote. (3) MERGE somente com INSERT
(WHEN NOT MATCHED THEN INSERT) pela chave _source_id + _record_hash, dentro de foreachBatch.
A quarentena usa a mesma lógica.
 
Justificativa: o checkpoint não protege contra o mesmo documento em arquivos diferentes (ex.: segunda
carga full), nem contra perda do checkpoint. O MERGE só com INSERT não duplica, não altera linhas
(respeitando o append-only) e guarda o histórico: um documento alterado na origem gera outro hash e
entra como nova versão. Também torna seguro o reprocessamento de um lote após falha. Alternativas
descartadas: append com deduplicação na leitura (Bronze suja), upsert com UPDATE (viola o append-only
e apaga o histórico) e sobrescrita de partição (apaga dados).
```
 
**Tratamento de schema drift:**

```
Decisão: o documento é guardado inteiro como texto JSON na coluna body; o schema da Bronze não muda.
O schema da landing é fixo no Auto Loader (6 colunas do contrato). Linhas que violam o contrato vão
para quarantine_records: JSON inválido (_corrupt_record), _source_id nulo, body sem _id ou com _id
diferente, hash que não confere com o body, coluna de controle nula ou campo fora do contrato
(rescuedDataColumn).
 
Justificativa: no MongoDB, campos novos, ausentes ou com tipos diferentes entre documentos são comuns
(ex.: age como texto num documento e número em outro). Com mergeSchema, cada variação mudaria a
tabela e tipos divergentes causariam conflito ou conversão forçada; com o body em texto, a Bronze fica
100% fiel à origem. O custo é levar a extração dos campos para a Silver (from_json com schema explícito
ou VARIANT), onde as regras de tipo ficam num lugar só. A quarentena garante que nenhum registro
inválido seja descartado em silêncio nem derrube o lote.
```
 
**Modos de carga por coleção:**

 
| Coleção | Modo | Watermark field | Justificativa |
|---|---|---|---|
| movies | incremental | `lastupdated` (string) | ~ 21 mil documentos com campo de atualização; o texto tem formato fixo `AAAA-MM-DD HH:MM:SS`, então a comparação alfabética segue a ordem cronológica. Documentos sem o campo também vão para a landing, mas não contam para a watermark |
| comments | incremental | `date` (ISODate) | Maior coleção (~41 mil) e cresce por inserção; a data nativa permite filtro `>` direto. É a coleção usada nas execuções 2 e 3 |
| users | full | — | Pequena (185) e sem campo de atualização confiável; reler tudo é barato, e o `MERGE` descarta o que já existe. `password` é excluído na consulta |
| theaters | full | — | ~1,5 mil documentos, sem campo de atualização |
| sessions | full | — | 1 documento, podendo estar vazia; sem campo de atualização. `jwt` é excluído na consulta |
| embedded_movies | full | — | ~3,5 mil documentos; com `plot_embedding` excluído na consulta, a releitura completa é leve e evita depender de um segundo campo de watermark |
 
---
 
## Diagrama da sua solução
 
### Fluxo de dados
 
```mermaid
flowchart LR
    subgraph ORIGEM["MongoDB Atlas"]
        M[("sample_mflix<br/>6 coleções")]
    end
 
    subgraph DBX["Databricks — Unity Catalog (trabalho_mflix)"]
        direction LR
        subgraph A["jobs/ingestion_job"]
            E["Extração em lotes<br/>projection + retry<br/>filtro por watermark"]
        end
        L[["landing.mflix (Volume)<br/>colecao/colecao_ts_id.jsonl"]]
        subgraph B["jobs/bronze_job"]
            AL["Auto Loader<br/>availableNow + checkpoint"]
            V{"Validação<br/>do contrato"}
            R["Reconciliação<br/>e status"]
        end
        BR[("bronze.&lt;colecao&gt;<br/>append-only<br/>partição _ingestion_date")]
        Q[("bronze.quarantine_records")]
        LOG[("bronze.control_ingestion_log")]
    end
 
    M -->|"find em lotes"| E --> L --> AL --> V
    V -->|"válidos: MERGE só INSERT"| BR
    V -->|"inválidos: MERGE só INSERT"| Q
    BR --> R
    Q --> R
    E -.->|"abre a execução:<br/>qtd_lida_origem, watermark"| LOG
    R -.->|"contagens, qualidade,<br/>status, fecha"| LOG
    LOG -.->|"watermark da última<br/>execução elegível"| E
```
 
### Orquestração
 
```mermaid
flowchart LR
    subgraph P["Job mflix_pipeline (diário, alerta por e-mail)"]
        S["setup<br/>notebooks/07_setup_bronze<br/>publica a lista de coleções"] --> FE["colecoes<br/>For each, concorrência 1"]
    end
    subgraph C["Job mflix_colecao (parâmetro collection)"]
        X["extracao<br/>jobs/ingestion_job<br/>2 retentativas"] -->|"taskValues:<br/>ingestion_result"| BZ["bronze<br/>jobs/bronze_job"]
    end
    FE -->|"para cada coleção"| C
```
 
### Ciclo de vida de uma execução no log
 
```mermaid
sequenceDiagram
    participant A as ingestion_job
    participant LOG as control_ingestion_log
    participant LD as Landing
    participant B as bronze_job
    participant BR as Bronze e quarentena
 
    A->>LOG: start_log (status NULL, watermark_inicial)
    A->>A: extrai em lotes desde a watermark
    A->>LD: grava o .jsonl completo (nenhum, se 0 documentos)
    A->>LOG: qtd_lida_origem e watermark_final
    A->>B: taskValues (_ingestion_id, coleção)
    B->>LD: Auto Loader lê os arquivos novos
    B->>BR: MERGE dos válidos e dos inválidos
    B->>LOG: gravadas, ignoradas, quarentena, checagens, status, end_time
    Note over A,LOG: Se a extração falhar, a extração grava FAILED e fecha a linha; a Bronze não roda
```
 