# Releasing `praxis-bulk-starter`

**RC.3 em preparação.** A revisão dos diagnósticos passou pelos testes focais sem banco e pelo empacotamento sem assinatura. O gate integral permanece pendente. A criação da tag requer a conclusão das validações pré-corte e autorização de publicação.

## Validação antes do corte

Os testes e o empacotamento integrais do repositório usam os comandos abaixo. O perfil `ci-smoke-unit` inclui 22 testes acoplados a H2 nas suítes de JDBC, JPA e autoconfiguração. O `clean verify` assinado da esteira de publicação também seleciona esse perfil.

```bash
mvn -B -P ci-smoke-unit clean test
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools/release -p 'test_*.py' -v
mvn -B -P release,ci-smoke-unit -Dgpg.skip=true clean package
mvn -B -P release clean
```

No workspace `praxis-plataform`, toda validação que depende de banco exige uma branch remota Neon isolada e atribuída ao ensaio, conforme `docs/engineering/ciclo-de-vida-neon.md` na raiz do workspace. Enquanto os 22 testes exigirem H2, execute apenas a seleção sem banco e registre o gate integral como pendente. Configurar uma URL Neon por si só não troca o banco fixado nas fixtures.

Mudanças em `src/main/resources/db/bulk/migration/` ou no `JdbcBulkStore` exigem também prova de migração e concorrência em PostgreSQL 17 na branch Neon atribuída. A alteração de diagnóstico da RC.3 preserva SQL e armazenamento. O workflow manual `bulk-postgres-migration.yml` usa PostgreSQL 17 no runner e, portanto, não atende à exigência de Neon do workspace.

## Publicação

1. Após concluir as validações pré-corte e obter autorização, dispare `.github/workflows/release.yml` em `main` com `create_tag=true` e `version=0.1.0-rc.3`. O workflow confere o HEAD remoto e a disponibilidade da tag, aplica a versão ao POM e só cria um commit se o POM tiver mudado.
2. Acompanhe a publicação disparada pela tag e aguarde o POM da coordenada `io.github.codexrodrigues:praxis-bulk-starter:0.1.0-rc.3` ficar disponível no Maven Central antes de atualizar os consumidores.
