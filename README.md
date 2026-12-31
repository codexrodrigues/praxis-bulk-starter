# Praxis Bulk Starter (`v2` Spring-Native)

Starter Spring Boot para execucao governada de operacoes em lote em duas fases (`Evaluate / Preview -> Confirm`) na plataforma Praxis, preservando 100% do contrato HTTP/OpenAPI consumido pelo `praxis-ui-angular` (`@praxisui/core` / `@praxisui/crud`).

## Principios

- **Zero PL/pgSQL, triggers ou `SECURITY DEFINER`:** persistencia relacional padrao em **4 tabelas** (`praxis_bulk_proposal`, `praxis_bulk_proposal_item`, `praxis_bulk_execution`, `praxis_bulk_execution_item`) gerenciada por Flyway padrao (`postgresql` / `h2`).
- **Auto-descoberta + Capabilities:** implementa `BulkCapabilityContractProvider` do `praxis-metadata-starter`, projetando `GET /capabilities` e `GET /actions` diretamente dos controllers sem publicacao CAS em banco.
- **Execucao Spring padrao:** `SpringSyncBulkExecutor` usa `TransactionTemplate` (`PER_ITEM` com `REQUIRES_NEW` e gravacao incremental de recibos + renovacao de lease; `ATOMIC` com `REQUIRES_NEW`, rollback completo e suporte a `BulkAtomicCommandHandler`).
- **Multi-tenant & `schema-per-tenant`:** `JdbcBulkStore` qualifica explicitamente o schema configurado (`praxis.bulk.schema`), ignora headers `X-Tenant-Realm` / `X-Tenant-ID` por padrao (habilite apenas atras de proxy/gateway confiavel com `praxis.bulk.trust-tenant-headers=true`), escopa idempotencia por `(tenantScope, actor, operationId, idempotencyKey)` e impoe autorizacao fail-closed na leitura e confirmacao (`actor == ownerActor` + hook por pagina sobre `facts`).
- **Isolamento opcional de `DataSource`:** compartilha o banco primario por padrao (recomenda-se `spring.jpa.open-in-view=false` ou dimensionamento de pool adequado ao `REQUIRES_NEW`) ou cria `bulkDataSource` / `bulkTransactionManager` dedicados ao configurar `praxis.bulk.datasource.url`. Em PostgreSQL com Flyway, inclua `org.flywaydb:flyway-database-postgresql`.
- **Controllers suportados:** `AbstractBulkResourceController` e `AbstractBulkDuplicateDraftResourceController` (combinando `/duplicate-draft` com os endpoints canonicos bulk), alem das subclasses opt-in `AbstractBulkCreateResourceController` e `AbstractBulkCreateDuplicateDraftResourceController` para expor explicitamente `POST /bulk/create/evaluation` e `POST /bulk/create` (com suporte opcional a `FOUR_EYES`) sem adicionar rotas novas aos controllers existentes.

## Configuracao basica (`application.yml`)

```yaml
praxis:
  bulk:
    enabled: true
    store: jdbc # jdbc | memory
    schema: praxis_bulk
    default-max-targets: 200
    proposal-ttl: 10m
    trust-tenant-headers: false
    flyway:
      enabled: false
    maintenance:
      schedule-enabled: false
      fixed-delay: 5m
```

## Validação e release

O perfil Maven `ci-smoke-unit` executa os testes unitários e de composição Spring sem banco. A CI também executa os contratos Python de release. A prova de persistência é executada pelo operador fora do GitHub Actions em uma branch Neon PostgreSQL 17 dedicada. Ela cobre 19 métodos de JDBC, JPA, migração Flyway e concorrência.

Antes do corte, um PR acrescenta o recibo da prova como única alteração sobre o commit da versão final. A tag aponta para o commit testado e referencia a integração do recibo na `main`. O workflow verifica esse vínculo antes de assinar e publicar os artefatos. [Guia de release](RELEASING.md) · [Política de Actions](ACTIONS-RELEASE-POLICY.md)

## Notas de versão

### 0.1.0-rc.3 (em preparação)

Quando a política de um alvo retorna HTTP 503 durante a avaliação, inclusive na autorização individual, o tradutor padrão grava a categoria `UNAVAILABLE`, o código `BULK_UNAVAILABLE` e uma mensagem pública genérica. Isso inclui respostas 503 que o adaptador recebe por `RestClient` ou `RestTemplate`. O diagnóstico por alvo de uma `BulkExecutionException` tipada conserva seu código público. Um único alvo bloqueado torna a proposta `BLOCKED` e sua confirmação retorna HTTP 409 com `BULK_PROPOSAL_BLOCKED`.

Se a indisponibilidade só aparece durante a confirmação, o resultado identifica o alvo afetado. Em `PER_ITEM`, os demais podem ser confirmados. Em `ATOMIC`, uma falha atribuível a um alvo desfaz o lote e os demais ficam `NOT_PROCESSED`. Uma falha comum à seleção de identidades retorna HTTP 503 quando a dependência indica indisponibilidade. A releitura e o replay preservam os diagnósticos originalmente gravados, inclusive nos recibos de versões anteriores.
