# Praxis Bulk Starter (`v2` Spring-Native)

Starter Spring Boot para execucao governada de operacoes em lote em duas fases (`Evaluate / Preview -> Confirm`) na plataforma Praxis, preservando 100% do contrato HTTP/OpenAPI consumido pelo `praxis-ui-angular` (`@praxisui/core` / `@praxisui/crud`).

## Principios

- **Zero PL/pgSQL, triggers ou `SECURITY DEFINER`:** persistencia relacional padrao em **4 tabelas** (`praxis_bulk_proposal`, `praxis_bulk_proposal_item`, `praxis_bulk_execution`, `praxis_bulk_execution_item`) gerenciada por Flyway padrao (`postgresql` / `h2`).
- **Auto-descoberta + Capabilities:** implementa `BulkCapabilityContractProvider` do `praxis-metadata-starter`, projetando `GET /capabilities` e `GET /actions` diretamente dos controllers sem publicacao CAS em banco.
- **Execucao Spring padrao:** `SpringSyncBulkExecutor` usa `TransactionTemplate` (`PER_ITEM` com `REQUIRES_NEW` e gravacao incremental de recibos; `ATOMIC` com `REQUIRED` e suporte a `BulkAtomicCommandHandler`).
- **Multi-tenant & `schema-per-tenant`:** `JdbcBulkStore` qualifica explicitamente o schema configurado (`praxis.bulk.schema`) e impoe autorizacao fail-closed na leitura (`actor == ownerActor` + hook por pagina sobre `facts`).
- **Isolamento opcional de `DataSource`:** compartilha o banco primario por padrao ou cria `bulkDataSource` / `bulkTransactionManager` dedicados ao configurar `praxis.bulk.datasource.url`.

## Configuracao basica (`application.yml`)

```yaml
praxis:
  bulk:
    enabled: true
    store: jdbc # jdbc | memory
    schema: praxis_bulk
    default-max-targets: 200
    proposal-ttl: 10m
    flyway:
      enabled: false
```
