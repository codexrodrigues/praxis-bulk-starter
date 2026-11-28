# Actions no fechamento de versoes (`praxis-bulk-starter`)

O padrao durante o desenvolvimento e **zero execucoes remotas**. Valide localmente com:
- `mvn -B -P ci-smoke-unit clean test` (unitarios + smoke em H2/Flyway)
- `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools/release -p 'test_*.py' -v`

## Fluxo de release deste repositorio

- `.github/workflows/release.yml` e disparado exclusivamente por `workflow_dispatch` em `main` com `create_tag=true` ou por `push` de tag `v*`.
- Nao ha gatilhos em `push` de `main` ou `pull_request`.
- A publicacao no Maven Central executa uma unica sessao Maven (`mvn -B -P release,ci-smoke-unit -Dgpg.skip=false -Dgpg.keyname="${GPG_KEY_ID}" clean verify`), valida o bundle assinado com `tools/release/central_bundle.py`, preserva o bundle em artifact antes do upload e envia via `tools/release/publish_central.py --budget-minutes 30 --wait-for accepted`.
- Nenhum banco externo na nuvem (Neon) e usado pela esteira de publicacao.
- A prova de migracao e concorrencia em PostgreSQL real fica isolada no workflow manual `.github/workflows/bulk-postgres-migration.yml` (`workflow_dispatch` com `services: postgres:17` em `localhost:5432`), executada apenas quando houver alteracao de SQL/JDBC ou sob demanda de corte.
