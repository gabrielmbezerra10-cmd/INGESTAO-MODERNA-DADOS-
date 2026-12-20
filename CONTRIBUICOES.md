# Registro de Contribuições

## Grupo: <nome do grupo>

| Membro | Contribuições principais |
|--------|--------------------------|
| Gabriel Maia | **Extração e controle:** criação dos secrets (`00_setup_secrets`), configuração (`01_config`), extração em lotes com projection, paginação por `_id` e retry (`02_extractor`), gravação da landing e hash (`03_landing`), watermark e log da extração (`04_control`), job de extração (`jobs/ingestion_job`), testes unitários (`05_unit_tests`), correções de integração (watermark com `PARTIAL`, documentos sem watermark, mensagens de erro com URI mascarada) |
| Caio Viana | **Camada Bronze e qualidade:** estrutura do Data Lake e DDL (`07_setup_bronze`), carga com Auto Loader, idempotência com `MERGE`, validação de contrato e quarentena (`08_loader_bronze`), reconciliação, checagens de qualidade e status (`09_reconciliacao`), laboratórios (`10_…`, `11_…`), job da Bronze (`jobs/bronze_job`), reset do ambiente (`06_reset_ambiente`), Jobs e orquestração (`jobs/*.yaml`), reorganização do repositório, execuções e evidências |
| Ambos | — | Contrato entre as frentes (`docs/CONTRATO.md`), arquitetura, revisão cruzada dos Pull Requests, README e apresentação |

## Detalhamento por commit

> Saída de `git log --oneline --no-merges --author="<nome>"` para cada membro.

### Gabriel Maia (`gabrielmbezerra10-cmd`)
```
824ccd0 Melhoria: alteração na regra de watermark
0c000ea melhoria: limita collect na validação de execuções abertas
573a562 Bug Fix: remover duplicidade da função convert_watermark
1bcb61c melhoria: melhora detalhamento das exceções no log
3feff4a fix: centralizar criação da infraestrutura na B1
853d33f Bug Fix: considerar tambem o status PARTIAL
c39f4e6 Bug fix: tratamento de documentos sem watermark na landing
f66ac1b Bug fix
7736267 Parte Gabriel
```

### Caio Viana (`CaioCasteloB`)
```
200c25b evidencias execucao
3141978 update jobs yaml
676b888 criando notebook para reset de ambiente
8ce4674 acrescentando jobs de colecao e pipeline
829cc43 adicionando publicaçao de lista de coleções no job
727f96e corrigindo %pip no extractor e criando jobs/bronze_job
73b4aae reorganizando pastas
eccd89e reconciliação, checagens e status no log + update do contrato.md
1dc6bdd validação de contrato e quarentena na carga da Bronze
423024f Garantindo idempotência na Bronze com MERGE por _source_id + _record_hash
57ef5ac carga da landing para a bronze com Auto Loader
31c6ecc criando estrutura do data lake e arquivos de configuração
```
