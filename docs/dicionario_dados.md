# Dicionário de dados e métricas

**Convenções:** catálogo original `workspace`; nomes abaixo omitem o sufixo `_escala_5000` e o prefixo do esquema. O piloto utiliza `_piloto`. IDs são fictícios; chaves lógicas validadas por consultas, não restrições físicas. Valores monetários em colunas `*_centavos` são inteiros BRL × 100; `*_brl` já são reais. `*_bp` são pontos-base (10.000 = 100%), `*_pct` pode ser percentual explícito de 0 a 100, `*_pp` pontos percentuais, taxas e probabilidades sem sufixo normalmente proporções 0–1. Consultar o contrato e a fórmula no notebook. Nulo significa indisponível, não aplicável ou acompanhamento incompleto; não imputar automaticamente zero.

## Bronze e Silver

| Tabela | Grão/chave lógica | Campos de negócio e significado |
|---|---|---|
| clientes | cliente_id | criado_em (cadastro), segmento_inicial (simulação, não variável do modelo) |
| cartoes | cartao_id | cliente_id, emitido_em, vencimento_em, modalidade |
| estados_cartao | evento_estado_id | cartao_id, evento_em, estado, motivo; estado vale a partir do evento |
| eventos_relacionamento | evento_relacionamento_id | cliente_id, evento_em, tipo, canal, permitido (preferência sintética quando aplicável), motivo |
| autorizacoes (Bronze) | linha_bruta_id | tentativa_id (pode repetir retransmissões), cartao_id, estabelecimento_id sintético, evento_em, valor_centavos positivo, moeda BRL, canal, decisao, motivo_recusa (nulo se não recusada) |
| eventos_financeiros | evento_financeiro_id | tentativa_id aprovado, evento_em, tipo (CONFIRMACAO, REVERSAO, PERDA conforme gerador), valor_centavos assinado, receita_centavos assinado, custo_centavos e perda_centavos não negativos |
| autorizacoes (Silver) | tentativa_id | atributos de negócio acima + linha_bruta_referencia (MIN da chave), qtd_registros_brutos, qtd_retransmissoes |
| vinculos_episodios (Silver) | tentativa_id | atributos observáveis da tentativa, episodio_id estimado (ID da primeira tentativa), ordem_tentativa |
| episodios (Silver) | episodio_id | cartao_id, cliente_id, estabelecimento_id, valor_centavos, moeda, canal, inicio_em, fim_em, qtd_tentativas, decisao_inicial, motivo_inicial, aprovacao_em, qtd_aprovacoes, confirmacao_em, volume_liquido_centavos, receita_centavos, custo_centavos, perda_centavos, motivo_investigavel, janela_24h_completa, janela_7d_completa, recuperou_24h, recuperou_7d, confirmou_7d, contribuicao_centavos |

Nos seis contratos Bronze da escala 5000: `lote_id`, `origem`, `versao_gerador`, `ingestao_em` documentam geração. Cinco tabelas Silver preservam os campos da origem; autorizações deduplicadas têm esquema próprio. Timestamps UTC. A tabela Controle `verdade_vinculos` contém uma linha por tentativa_id com episodio_verdade_id (somente avaliação pós-vínculo) e metadados de geração. Para os tipos físicos LONG, STRING, TIMESTAMP, BOOLEAN e esquemas efetivos, consultar 04B célula 4 e 04C células 1, 3, 9–10.

### Métricas fundamentais

| Métrica | Numerador / denominador ou cálculo | Observação |
|---|---|---|
| Aprovação por tentativa | 140.695 / (140.695 + 22.407) = 86,26% | 1.177 indeterminadas não são recusas |
| Aprovação inicial | episódios inicialmente aprovados / (aprovados + recusados inicialmente) | Primeira decisão, não tentativa posterior |
| Recusa inicial | episódios inicialmente recusados / decisões iniciais definidas | Taxa de canal anual usa contagens, mensal padronizada usa pesos conjuntos |
| Recuperação espontânea 7d | 3.051 / 19.121 = 15,96% | Inicialmente recusados com janela completa; aprovação após início até 7d |
| Confirmação 7d | 2.980 / 19.121 = 15,58% | Confirmação do mesmo episódio até 7d |
| Sem aprovação 7d | 19.121 − 3.051 = 16.070 | Não abandono; sem aprovação nessa janela |
| Volume sem aprovação | soma de valor_centavos desses episódios | R$ 3.031.049; não perda financeira |
| Volume investigável | mesma soma condicionada a motivo_investigavel | R$ 2.177.757; inclui restrição financeira; não elegibilidade CRM |
| Contribuição observada | receita líquida de reversões − custos − perdas | R$ 283.709,61 − R$ 71.150,50 − R$ 46.843,00 = R$ 165.716,11 |
| Recorrência 30d | clientes maduros com compra distinta iniciada depois do índice e confirmada até 30d / clientes maduros | Não inclui recuperação do próprio índice; não é churn ou causalidade |
| Elegibilidade CRM | decisão hierárquica em t0 (06A), sem desfechos futuros | Preferência sintética ≠ consentimento; um índice por cliente |
| Resultado incremental simulado | 1.000 × diferença ponderada das contribuições médias por grupo, por intenção de tratar | Desconta custo da intervenção; não efeito real |
| AP | precisão média na curva precisão-cobertura (average precision) | Não é área trapezoidal sob PR |
| ROC AUC | capacidade de discriminar classes | Não mede calibração nem valor em capacidade fixa |
| KS | máxima diferença entre taxas acumuladas de positivos e negativos | Não é política de crédito |
| Brier | média de (probabilidade − rótulo)² | Menor é melhor no mesmo recorte |
| Precisão em top 10% | positivos selecionados / observações selecionadas mensalmente | 816 selecionadas no teste; modelo 193 vs recência 191 |
| Cobertura | positivos selecionados / positivos existentes | Mesma unidade cliente-data |
| Lift | precisão da lista / prevalência do recorte | Referência média, não incremento vs recência |
| PSI | divergência de proporções por faixas fixadas no treino; limites ilustrativos | Não garante estabilidade de distribuição real |

**Janelas:** corte exclusivo 01/01/2026 UTC; maturidade exige fim da janela estritamente anterior ao corte. Não calcular média simples de taxas entre meses. Em 05D o índice é a primeira decisão inicial definida observada desde fevereiro (janeiro é histórico), não primeira compra da vida. Recência é tempo desde confirmação; frequência conta episódios confirmados inclusive se posteriormente revertidos; valor financeiro líquido é outra medida.

## Gold: inventário físico e granularidade

A lista de 45 tabelas abaixo é conferida com as definições Python/SQL. Tabelas com identificadores permanecem internas, mesmo sintéticas; apenas agregados autorizados no 08A são incluídos no CSV de demonstração.

| Notebook | Tabela | Grão |
|---|---|---|
| 05A | `autorizacoes_mensais` | mês da tentativa |
| 05A | `episodios_mensais` | mês do início do episódio |
| 05A | `financeiro_mensal` | mês do evento financeiro |
| 05A | `recuperacao_por_motivo` | motivo inicial × indicador investigável |
| 05A | `resumo_executivo` | ano/escala, linha única |
| 05B | `friccoes_mensais_canal` | mês de início × canal |
| 05B | `friccoes_canal` | canal |
| 05B | `friccoes_motivo_canal` | canal × motivo inicial × indicador investigável |
| 05B | `friccoes_horario_canal` | dia da semana × início da faixa de 6h UTC × canal |
| 05B | `friccoes_estabelecimento_canal` | estabelecimento × canal (não exportado) |
| 05C | `perfil_clientes` | cliente (inclusive sem episódio) |
| 05C | `segmentos_clientes` | segmento exclusivo |
| 05C | `matriz_rfv_clientes` | perfil de atividade × faixa de valor |
| 05D | `base_coortes` | cliente índice |
| 05D | `coortes_mensais` | mês do índice × decisão inicial |
| 05D | `coortes_uso_anterior` | faixa de uso anterior × decisão inicial |
| 05E | `carteira_prioridades` | regra/motivo inicial |
| 05E | `prioridades_motivo_canal` | motivo × canal |
| 05E | `prioridades_frente` | frente de decisão |
| 06A | `elegibilidade_crm` | episódio recusado/indeterminado |
| 06A | `indices_piloto_crm` | cliente, primeiro episódio elegível |
| 06A | `resumo_elegibilidade_crm` | decisão inicial × motivo × status |
| 06B | `atribuicao_piloto_crm` | cliente índice maduro |
| 06B | `equilibrio_piloto_crm` | estrato de atribuição |
| 06B | `referencia_historica_piloto_crm` | cliente índice maduro |
| 06B | `dimensionamento_piloto_crm` | métrica × efeito-alvo |
| 06C | `desfechos_simulados_crm` | cenário × cliente índice |
| 06C | `efeitos_simulados_crm` | cenário |
| 06C | `sensibilidade_amostra_crm` | cenário × tamanho por grupo |
| 06C | `protecoes_simulacao_crm` | cenário |
| 07A | `base_modelo_recorrencia` | cliente × data de referência |
| 07A | `perfil_temporal_modelo_recorrencia` | data de referência × amostra |
| 07A | `perfil_amostras_modelo_recorrencia` | amostra temporal |
| 07B | `avaliacao_modelos_recorrencia` | amostra × modelo |
| 07B | `previsoes_modelo_recorrencia` | cliente × data de referência (validação/teste) |
| 07B | `avaliacao_temporal_modelo_recorrencia` | data × amostra × modelo |
| 07B | `calibracao_modelo_recorrencia` | amostra × modelo × faixa de probabilidade |
| 07B | `incerteza_modelo_recorrencia` | modelo × métrica |
| 07C | `interpretabilidade_modelo_recorrencia` | modelo × amostra × tipo × variável ou família |
| 07C | `monitoramento_distribuicoes_recorrencia` | data × variável (modelo/referência fixos) |
| 07C | `monitoramento_desempenho_recorrencia` | data × amostra × modelo |
| 07C | `comparacao_capacidade_recorrencia` | amostra × nível (mensal/amostra) × data × capacidade |
| 07C | `incerteza_capacidade_recorrencia` | modelo × amostra × capacidade × métrica |
| 07C | `diagnostico_friccao_modelo_recorrencia` | amostra × segmento de fricção |
| 08A | `pacote_interface_pagamentos` | versão × seção × ordem (chave lógica do JSON) |

## Controle

Manifestos de geração/Silver/Gold e respectivas auditorias: IDs de execução e de origem, status, contagem de testes e tabelas; registro de modelo com ambiente, parâmetros, hashes e artefato privado; decisão de governança, sem liberação operacional. Conferir nomes e DDL nos notebooks produtores. Ver [Arquitetura](arquitetura.md) e [Qualidade](qualidade_e_limites.md).

## Contrato de exportação (08A)

O arquivo [contrato_exportacao.csv](contrato_exportacao.csv) documenta cada campo da carga JSON, seção, chave, origem, tipo observado e unidade. Tipos são de representação JSON, não tipos físicos Spark; linhas nulas são preservadas. Origem de consultas agregadas explicitada; metadados são gerados pelo 08A. O CSV original está em [resultados](../resultados/08A_pacote_interface_executiva.csv).

| Seção | Registros | Chave de exportação | Fonte |
|---|---:|---|---|
| autorizacoes_mensais | 12 | mes | pagamentos_gold.autorizacoes_mensais |
| coortes_mensais | 22 | mes_indice, decisao_indice | pagamentos_gold.coortes_mensais |
| coortes_uso_anterior | 6 | faixa_uso_anterior, decisao_indice | pagamentos_gold.coortes_uso_anterior |
| crm_dimensionamento | 9 | metrica, efeito_alvo | pagamentos_gold.dimensionamento_piloto_crm |
| crm_elegibilidade | 9 | status_elegibilidade | pagamentos_gold.elegibilidade_crm |
| crm_equilibrio | 4 | estrato | pagamentos_gold.equilibrio_piloto_crm |
| crm_estratos | 4 | canal_crm_simulado, faixa_uso_anterior | pagamentos_gold.indices_piloto_crm |
| crm_historico | 1 | clientes | pagamentos_gold.referencia_historica_piloto_crm |
| crm_protecoes | 6 | cenario | pagamentos_gold.protecoes_simulacao_crm |
| crm_sensibilidade | 10 | cenario, n_por_grupo | pagamentos_gold.sensibilidade_amostra_crm |
| crm_simulacao | 6 | cenario | pagamentos_gold.efeitos_simulados_crm |
| episodios_mensais | 12 | mes | pagamentos_gold.episodios_mensais |
| financeiro_mensal | 12 | mes | pagamentos_gold.financeiro_mensal |
| friccoes_canal | 2 | canal | pagamentos_gold.friccoes_canal |
| friccoes_horario_canal | 56 | canal, dia_semana, hora_inicio_utc | pagamentos_gold.friccoes_horario_canal |
| friccoes_mensais_canal | 24 | mes, canal | pagamentos_gold.friccoes_mensais_canal |
| friccoes_motivo_canal | 14 | canal, motivo_inicial | pagamentos_gold.friccoes_motivo_canal |
| metadados | 1 | versao | 08A (metadados da exportação) |
| ml_capacidade | 6 | amostra, capacidade_pct | pagamentos_gold.comparacao_capacidade_recorrencia |
| ml_friccao | 6 | amostra, segmento_friccao | pagamentos_gold.diagnostico_friccao_modelo_recorrencia |
| ml_governanca | 1 | modelo | pagamentos_controle.decisao_governanca_recorrencia |
| ml_importancia | 15 | tipo, variavel_ou_familia | pagamentos_gold.interpretabilidade_modelo_recorrencia |
| ml_incerteza | 4 | metrica | pagamentos_gold.incerteza_modelo_recorrencia |
| ml_incerteza_capacidade | 2 | metrica | pagamentos_gold.incerteza_capacidade_recorrencia |
| ml_modelos | 7 | amostra, modelo | pagamentos_gold.avaliacao_modelos_recorrencia |
| ml_monitoramento | 4 | data_ref | pagamentos_gold.monitoramento_desempenho_recorrencia |
| ml_psi | 54 | data_ref, variavel | pagamentos_gold.monitoramento_distribuicoes_recorrencia |
| prioridades | 7 | regra_id | pagamentos_gold.carteira_prioridades |
| resumo | 1 | tentativas | pagamentos_gold.resumo_executivo |
| segmentos | 8 | segmento | pagamentos_gold.segmentos_clientes |

## Modelo: variáveis autorizadas (07A/07B)

- `episodios_30d`
- `episodios_90d`
- `aprovados_inicio_30d`
- `recusados_inicio_30d`
- `decisoes_definidas_30d`
- `recusas_investigaveis_30d`
- `online_30d`
- `confirmacoes_30d`
- `confirmacoes_60d`
- `confirmacoes_90d`
- `recencia_confirmacao_segundos`
- `valor_solicitado_confirmacoes_30d_centavos`
- `valor_solicitado_recusas_30d_centavos`

População do modelo: cliente-data com confirmação nos 60 dias anteriores à data de referência. Alvo: `sem_nova_compra_30d`, derivado exclusivamente depois da data de referência; 1 = ausência de nova compra distinta confirmada em 30 dias. IDs, data, partição temporal e alvo não são atributos preditores. Consulte a [ficha de modelo](historico/ficha_modelo_recorrencia_v1.md).
