# Inteligência de Pagamentos e Recuperação de Receita
## Arquitetura e contrato de dados — v1.0
Status: especificação lógica proposta; configuração inicial do ambiente validada pelas capturas do usuário em 25/11/2026 (F3-01). Catálogo confirmado: workspace. Modelo de negócio ainda não implementado.

### Decisões
- Databricks Free Edition para aprendizado não comercial; SQL principal, Python/PySpark para geração e processamento quando útil, Delta Lake para tabelas gerenciadas, Unity Catalog para organização. GitHub Free para versionamento. Streamlit candidato à interface pública; Power BI Desktop alternativa. IA condicional. Sem serviço pago, sem API, sem credencial no código.
- Um workspace pessoal existente; catálogo gravável identificado no ambiente; quatro schemas com prefixo exclusivo `pagamentos_`. Não criar novo catálogo sem necessidade. Se faltar CREATE SCHEMA, investigar permissões; fallback a um schema gravável com prefixos exclusivos somente após revisão. Nunca usar catálogo corporativo ou de amostras.
- Camadas Bronze (origem, inclusive duplicatas), Silver (registros válidos, integridade, reconstrução), Gold (consumo), Controle (testes, execução e verdade sintética de referência). O identificador verdadeiro de episódio não entra nos atributos do algoritmo de vínculo.
- Valores BRL em centavos inteiros BIGINT; timestamps UTC, apresentação em America/Sao_Paulo; intervalos de acompanhamento definidos por tempo decorrido. IDs fictícios STRING. Data de corte fixa por execução e seed documentada na Fase 4. Chaves lógicas serão verificadas por testes, não presumidas como restrições impostas pelo Unity Catalog.

### Modelo lógico proposto — Silver
| Tabela | Grão | Chave lógica | Referências | Campos principais |
|---|---|---|---|---|
| clientes | um cliente fictício | cliente_id | — | criado_em, segmento inicial |
| cartoes | um cartão fictício | cartao_id | cliente_id | emitido_em, modalidade |
| estados_cartao | evento de alteração do cartão | evento_estado_id | cartao_id | evento_em, estado, motivo |
| autorizacoes | solicitação lógica de autorização deduplicada | tentativa_id | cartao_id | estabelecimento_id fictício, evento_em, valor_centavos, moeda, canal, decisao, motivo_recusa |
| eventos_financeiros | evento de confirmação, reversão ou ajuste | evento_financeiro_id | tentativa_id aprovada, quando aplicável | evento_em, tipo, valor_centavos, receita_centavos, custo_centavos, perda_centavos; convenção de sinal documentada |
| eventos_relacionamento | evento de preferência, contato ou reclamação simulado | evento_relacionamento_id | cliente_id | evento_em, tipo, canal, permitido, motivo |
| episodios | agrupamento reconstruído de tentativas | episodio_id | cartao_id, tentativa_inicial_id | inicio_em, decisao_inicial, valor_inicial_centavos, motivo_inicial, ambiguo |
| episodio_tentativas | vínculo estimado entre episódio e tentativa | tentativa_id | episodio_id, tentativa_id | regra_versao, indicador_ambiguidade |

Campos exatos e nulabilidade serão consolidados antes do gerador. `motivo_recusa` é aplicável a recusas; respostas indeterminadas são categoria separada; valores de autorização positivos; ajustes financeiros podem ser assinados. Histórico de estado e preferências será consultado no instante índice. Chaves e timestamps serão testados. Estabelecimento é identificador sintético sem dados de terceiros; dimensão adicional só se necessária.

### Bronze
Clientes, cartões, eventos de estado, autorizações brutas, eventos financeiros e relacionamento. Metadados de execução: lote_id, origem, ingestao_em, versao_gerador. Preservar identificador de linha bruta distinto de tentativa_id para detectar duplicatas. Dados públicos agregados, se usados, ficam separados dos microdados simulados e não são apresentados como observações de clientes reais.

### Controle
- teste_ambiente_v1: três linhas de teste técnico, não transações.
- verdade_vinculos: tentativa_id, episodio_verdade_id; usada exclusivamente para avaliar precisão/cobertura do vínculo reconstruído, não para formar grupos.
- resultados_qualidade: execucao_id, teste_id, observado, esperado, status, executado_em.
- registro_execucoes: execucao_id, seed, versao, data_corte, status; sem tokens ou credenciais.

### Gold (proposta)
| Tabela | Grão | Finalidade |
|---|---|---|
| indicadores_pagamentos | data × canal × motivo inicial (conforme métrica) | denominadores e numeradores reconciliáveis; separar tentativas de episódios |
| recuperacao_episodios | episódio inicialmente recusado | elegibilidade no índice, janelas maduras 24h/7d, confirmação e ambiguidades |
| coortes_clientes | cliente × coorte índice | recorrência em 30d, comportamento anterior |
| recomendacoes | episódio × versão da regra | ação, motivo, bloqueio, responsável e prioridade |
| piloto_atribuicoes | cliente × piloto | grupo, instante índice, estrato; uma atribuição por cliente |
| piloto_resultados | cliente × piloto | desfechos, custos, contribuição e proteção por intenção de tratar |
| cenarios_financeiros | cenário × intervenção | premissas, contribuição incremental, ponto de equilíbrio |

### Testes de aceitação
1. Chaves não nulas e únicas na granularidade declarada; referências válidas ou rejeições documentadas.
2. Duplicatas brutas não inflam indicadores; valores conflitantes tratados e contabilizados.
3. Aprovação, recusa e indeterminação conciliam; confirmação financeira distinta de autorização.
4. Vinculação sem usar verdade sintética; medir pares corretos e cobertura, além de ambiguidades e análise de sensibilidade.
5. Janelas maduras e corte fixo; nenhuma informação futura entra na elegibilidade; recorrência em compra distinta.
6. Zero recomendações comerciais para bloqueios, suspeita de fraude, restrições do piloto e supressões.
7. Randomização por cliente sem sobreposição, ITT e custos/perdas sem dupla contagem.
8. Evidências e resultados agregados disponíveis fora do Databricks; sem dados privados.

### Plano de notebooks (não implementados, exceto fonte do 00)
00_configuracao_ambiente (SQL); 01_geracao_dados (Python); 02_tratamento_qualidade (SQL/PySpark); 03_reconstrucao_episodios (SQL); 04_indicadores_clientes (SQL); 05_recomendacoes_crm (SQL); 06_experimentacao_financas (SQL/Python); 07_modelo_preditivo (condicional).

### Repositório
README.md; docs/; notebooks/; testes/; resultados/ (agregados); produto/ (se aprovado); .gitignore. Repositório privado durante construção e público após revisão; sem exportações de dados reais, chaves, tokens ou IDs pessoais. Exportar notebook fonte e manter instruções de reprodução; não depender do acesso do recrutador ao workspace. Não vincular GitHub ao Databricks antes de avaliar necessidade.

### Referências oficiais
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/getting-started/free-edition
- https://docs.databricks.com/aws/en/notebooks/notebooks-manage
- https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-schema
- https://docs.github.com/en/get-started/learning-about-github/githubs-plans
- https://docs.streamlit.io/deploy/streamlit-community-cloud/manage-your-app
- https://learn.microsoft.com/en-us/power-bi/fundamentals/end-user-license
