# Preparação e publicação do Bulk Starter

## Validação da candidata

Execute as provas no commit candidato, com JDK 21 e árvore limpa. A suíte sem banco inclui os cinco testes de composição de `DataSource` e transações. A CI de PR e de `main` também executa os contratos Python.

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools/release -p 'test_*.py' -v
mvn -B -P release,ci-smoke-unit -Dgpg.skip=true clean package
```

O gate remoto requer Neon CLI `neon@9.10.0`, Python com `psycopg[binary]==3.2.13` e uma baseline de testes PostgreSQL 17 durável com um banco `neondb`. A autenticação local usa a sessão da CLI. O projeto e a branch pai são atribuições explícitas do responsável pela campanha. O runner cria uma child com prazo de 90 minutos, verifica a expiração nativa e o endpoint direto e cria um banco exclusivo dentro dela. As migrações usam o owner. As leituras, escritas e transações de domínio usam um login restrito ao qual a fixture concede os privilégios necessários nos schemas da prova.

```bash
# Defina BULK_NEON_PROJECT_ID e BULK_NEON_PARENT_ID para a baseline atribuída.
python3 tools/release/bulk_neon_gate.py
```

O runner executa o perfil Maven `neon-gate` e confere os relatórios de 18 métodos com o [inventário](tools/release/bulk-neon-tests.json). São nove testes JDBC, sete JPA, um Flyway com dados do host preexistentes e o teste PostgreSQL de concorrência que já existia. O recibo em `target/bulk-neon-gate.json` identifica commit, árvore, branch, endpoint, identidades e resultado por método. O sucesso exige todos os casos executados e a ausência da child e de seus endpoints após a limpeza. O gate comprova PostgreSQL 17. As migrações H2 continuam distribuídas no starter.

## Evidência externa e corte da RC.3

A prova com banco é executada pelo responsável pela candidata fora do GitHub Actions. Os workflows executam os testes sem banco, verificam o recibo por Git e consultam a revisão do PR no GitHub. A autenticação da CLI Neon permanece na máquina da prova.

1. Integre o código e a versão final do POM em `main`. Faça checkout do SHA resultante no topo de `main` e rode a prova sobre esse commit em uma árvore limpa. Preserve o recibo antes de outro `mvn clean`.
2. Partindo desse SHA, abra um PR com um único commit que adicione exclusivamente a cópia integral do recibo em `docs/release-evidence/bulk-neon/<SHA-completo-da-candidata>.json`. Um mantenedor com escrita deve integrar o PR enquanto o SHA testado ainda for o topo de `main`. Merge padrão, squash e rebase são aceitos. Em todos os casos, o primeiro pai do resultado deve ser o commit testado e a árvore deve coincidir com a do PR. No merge padrão, o segundo pai deve ser o próprio head do PR. Se `main` avançar antes da integração, repita a prova sobre o novo topo e abra o PR de recibo correspondente.
3. Com a evidência revisada e integrada no topo de `main`, o dispatch de `release.yml` com a versão exata verifica a prova, os contratos e o empacotamento. O padrão é `create_tag=false`. Quando houver autorização para cortar, selecione explicitamente `create_tag=true` para criar a tag anotada sobre o **commit testado**. O trailer `Bulk-Release-Attestation` referencia o commit que contém o recibo.
4. No evento de tag, a publicação confere novamente o vínculo entre fonte, evidência e revisão antes da assinatura e do envio ao Maven Central. Confirme a disponibilidade de `io.github.codexrodrigues:praxis-bulk-starter:0.1.0-rc.3` no Central antes de atualizar consumidores.

O gate pré-tag governa o corte pelo workflow oficial. Restringir a criação manual de tags `v*` no servidor exige uma regra de tags administrada separadamente no GitHub.

Uma interrupção da prova mantém a atribuição da child em `artifacts/bulk-neon-intent.json`. Com as mesmas variáveis de projeto e pai, execute `python3 tools/release/bulk_neon_gate.py --cleanup` para reconciliar a exclusão e os endpoints. Um ensaio interrompido exige nova prova completa para autorizar o corte.
