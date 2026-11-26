# Inteligência de Pagamentos e Recuperação de Receita

Projeto independente de portfólio, na perspectiva de uma instituição financeira emissora de cartões de crédito.

## Objetivo
Identificar fricções nas autorizações de pagamentos, analisar a recuperação de episódios e o comportamento de clientes, priorizar intervenções de Produto e CRM e estimar a contribuição financeira incremental, respeitando controles de risco.

## Situação atual
Ambiente Databricks configurado e teste inicial aprovado: quatro esquemas, três registros de controle e armazenamento Delta confirmado. Nenhum microdado de negócio foi gerado. Não existem resultados financeiros ou experimentais neste momento.

## Arquitetura
Databricks Free Edition, SQL, Python/PySpark conforme necessidade, Delta Lake e Unity Catalog. Camadas Bronze, Silver, Gold e Controle.

## Estrutura
- `docs/`: requisitos, arquitetura e registro da validação.
- `notebooks/`: código fonte para execução no Databricks.

## Reprodução inicial
Importar `notebooks/00_configuracao_ambiente.sql` em um ambiente Databricks Free Edition. Confirmar o catálogo pessoal gravável e ajustar o nome no comando USE CATALOG se necessário. Executar as células em ordem e confirmar três registros, três IDs distintos, três status distintos, resultado APROVADO e formato delta.

## Limitações e governança
Projeto em desenvolvimento. Serão utilizados dados fictícios reproduzíveis e, quando pertinentes, estatísticas públicas agregadas. Não há vínculo com uma instituição financeira real, campanhas reais ou comprovação de impacto em clientes reais.
