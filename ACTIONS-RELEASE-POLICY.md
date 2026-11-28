# GitHub Actions e corte de versões do Bulk Starter

## Desenvolvimento e CI

O workflow de CI roda nos pull requests, nos pushes de `main` e sob demanda. Com JDK 21, os comandos abaixo reproduzem os testes unitários e de composição Spring sem banco e os contratos offline de release. [Workflow de CI](.github/workflows/ci.yml)

```bash
mvn -B -P ci-smoke-unit clean test
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools/release -p 'test_*.py' -v
```

## Prova de persistência

O responsável pela candidata executa `python3 tools/release/bulk_neon_gate.py` em uma árvore limpa, fora do GitHub Actions, com a versão final já presente no POM. A prova usa uma branch Neon PostgreSQL 17 dedicada e cobre 18 métodos de JDBC, JPA, migração Flyway e concorrência. O runner confere cada método executado e a exclusão da branch e dos endpoints antes de emitir o recibo de sucesso. As credenciais da prova ficam na máquina do operador. [Preparação, atribuição e limpeza](RELEASING.md) · [Inventário de testes](tools/release/bulk-neon-tests.json)

## Pré-tag e publicação

1. Integre a candidata e o POM final em `main`, rode a prova sobre o SHA resultante e preserve o recibo sanitizado `target/bulk-neon-gate.json` antes de outro `mvn clean`. Abra um PR com um único commit filho desse SHA que adicione somente a cópia integral em `docs/release-evidence/bulk-neon/<SHA-completo-da-candidata>.json`. Um mantenedor com escrita registra o endosso ao integrar esse PR sobre o mesmo topo de `main`. Merge padrão, squash e rebase devem preservar o SHA testado como primeiro pai e produzir a mesma árvore do head do PR. O merge padrão deve ter esse head como segundo pai.
2. Com o commit de evidência no topo de `main`, o despacho de `release.yml` recebe `version` igual à versão do POM. O workflow verifica o PR e o recibo, faz checkout do commit testado e executa os contratos Python e o empacotamento Maven sem assinatura com `release,ci-smoke-unit`. O padrão `create_tag=false` executa a validação. No corte autorizado, selecione `create_tag=true` para criar a tag anotada no commit testado e registrar o SHA da evidência no trailer `Bulk-Release-Attestation`.
3. O push da tag `v*` aciona a publicação. O workflow verifica novamente a fonte, o PR e o recibo antes de importar a chave GPG. A sessão Maven `clean verify` executa os testes sem banco e assina os artefatos. O workflow valida e preserva o bundle antes de enviá-lo ao Maven Central e aguarda a aceitação. Confirme a disponibilidade da coordenada no Central antes de atualizar consumidores. [Workflow de release](.github/workflows/release.yml)

A garantia de validação antes da criação da tag se aplica ao workflow oficial. Restrições administrativas à criação manual de tags `v*` são configuradas separadamente nas regras de tags do GitHub.
