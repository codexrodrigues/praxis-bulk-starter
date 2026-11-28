# Releasing `praxis-bulk-starter`

1. Valide localmente antes de qualquer tag:
   ```bash
   mvn -B -P ci-smoke-unit clean test
   PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools/release -p 'test_*.py' -v
   mvn -B -P release,ci-smoke-unit -Dgpg.skip=true clean package
   mvn -B -P release clean
   ```
2. Se houve alteracoes em SQL (`src/main/resources/db/bulk/migration/`) ou `JdbcBulkStore`, execute localmente contra PostgreSQL 17 ou acione manualmente `.github/workflows/bulk-postgres-migration.yml`.
3. Quando a publicação estiver autorizada, dispare `.github/workflows/release.yml` em `main` com `create_tag=true`. Para a versão preparada neste corte, informe o input explícito `version=0.1.0-rc.3`. O workflow confere o HEAD remoto e a disponibilidade da tag, aplica a versão ao POM e só cria um commit se o POM tiver mudado.
4. Aguarde o Maven Central propagar a coordenada publicada (`https://repo1.maven.org/maven2/io/github/codexrodrigues/praxis-bulk-starter/<version>/praxis-bulk-starter-<version>.pom`) antes de atualizar consumidores.
