# Ficha de governança — modelo de ausência de nova compra em 30 dias

**Projeto:** Inteligência de Pagamentos e Recuperação de Receita  
**Autor do projeto:** Weegor Martins Lucio  
**Versão:** 1.0 (laboratório sintético, 26/11/2026)  
**Classificação:** protótipo analítico; uso operacional bloqueado.

## 1. Finalidade e população

Estimar a probabilidade de não observar uma nova compra distinta iniciada e confirmada nos 30 dias seguintes à referência, para clientes com ao menos uma confirmação nos 60 dias anteriores. A previsão é uma medida de comportamento observável em uma carteira sintética de cartões; não identifica abandono definitivo, motivo de inatividade, propensão a responder a contato, risco de crédito ou receita recuperável.

Uso permitido no projeto: análise agregada de carteira, comparação de métodos de ordenação, investigação de fricções e planejamento de estudos prospectivos. Uso proibido: disparo, seleção operacional de campanha, aumento de limite, desbloqueio, concessão de crédito, flexibilização de segurança, contato com cliente ou alegação de impacto causal. A elegibilidade e as regras de risco discutidas na fase 6 são independentes do escore.

## 2. Dados e construção temporal

- 5.000 clientes sintéticos, 158.361 episódios reconstruídos, 33.832 observações cliente-referência.
- Treinamento: abril–agosto de 2025 (17.864); validação: setembro–outubro (7.818); teste: novembro–dezembro (8.150).
- 13 variáveis observadas exclusivamente antes da referência: volumes de episódios, decisões iniciais, fricções, canal, confirmações, recência e valores solicitados brutos. Não há IDs como variáveis, dados reais, gênero, renda, score de crédito ou variáveis futuras.
- Um mesmo cliente pode reaparecer em períodos distintos, o que representa previsão retrospectiva para carteira conhecida; não valida generalização a clientes novos.
- As observações vêm de gerador sintético. Relações de comportamento e sazonalidade refletem premissas deste laboratório e não o mercado. A confirmação pode ser revertida depois; não representa volume líquido.

## 3. Treinamento, seleção e rastreabilidade

Foram comparados prevalência histórica, recência (regressão logística de uma variável), regressão logística de 13 variáveis e árvores impulsionadas por gradiente com histograma. Transformações e ajuste apenas no treino; seleção exclusivamente na validação por AP (precision-recall), com comparação de Brier e margem mínima de melhoria frente à recência. Não houve busca de hiperparâmetros no teste.

Vencedor: árvores impulsionadas por gradiente. O notebook 07B guarda em tabela Controle o binário próprio, SHA-256 dos dados e artefato, parâmetros, versões e regras; 07C restaura o mesmo artefato em ambiente de versões idênticas, sem novo treinamento, e reconcilia 15.968 escores de validação e teste. Não é serviço em produção nem registro de modelo de plataforma externa. Nunca desserializar binário joblib de origem desconhecida.

## 4. Evidências do 07B confirmadas no Databricks

| Indicador no teste | Prevalência | Recência | Árvores |
|---|---:|---:|---:|
| AP | 0,0872 | 0,1907 | 0,2372 |
| AUC ROC | 0,5000 | 0,6849 | 0,7436 |
| Brier Score | 0,08185 | 0,07834 | 0,07523 |
| Probabilidade média | 13,44% | 12,79% | 12,13% |
| Taxa observada | 8,72% | 8,72% | 8,72% |

Melhoria de AP contra recência: +0,04650 (IC percentil 95% de +0,02726 a +0,06373, 500 réplicas agrupadas por cliente). O intervalo isola variabilidade de amostragem da carteira nos dois meses finais, não mudanças de calendário, gerador ou treinamento. Há superestimação agregada das probabilidades de +3,41 pontos percentuais. O melhor Brier não garante calibração perfeita.

## 5. Governança e monitoramento recomendado

| Controle | Referência | Sinal ilustrativo | Tratamento proposto |
|---|---|---|---|
| Integridade | Manifestos, hashes, dimensões e esquema | Divergência ou coluna futura | Bloquear consumo; investigar origem e reexecutar a cadeia necessária |
| Distribuição das 13 variáveis | Treino; bordas congeladas | PSI >= 0,10 atenção; >= 0,25 alerta | Investigar qualidade, composição da carteira e sazonalidade |
| Distribuição do escore | Validação fora do treino | PSI >= 0,10 atenção; >= 0,25 alerta | Verificar mudança de população e faixa de escores |
| Calibração | Janela madura de 30 dias | Diferença absoluta probabilidade média vs taxa >= 2pp atenção; >= 3pp alerta | Não interpretar escore como probabilidade confiável; avaliar recalibração prospectiva |
| Discriminação | Recência no mesmo mês | Delta AP < 0,01 ou pior Brier | Rever benefício da complexidade |
| Capacidade analítica de 10% | Mesma base, listas de igual tamanho | Ganho < 1pp na precisão ou IC de delta inclui zero | Preferir simplicidade como referência de investigação, não como política de contato |
| Segurança e operação | Consentimento, estados, elegibilidade, proteção, economia | Ausência de evidência real | Bloquear implantação e não substituir controles |

Limiares ilustrativos definidos neste estudo após observar 07B; não são limites legais, padrões universais ou regras aprovadas de negócio. Monitorar distribuição imediatamente; desempenho/calibração apenas após maturação de rótulo. Em caso de desvio, investigar qualidade de dados e distribuição antes de recalibrar/retreinar. Se houver estudo real autorizado, usar amostra temporal nova e plano prospectivo, com aprovação dos responsáveis e salvaguardas. Não escolher capacidade/corte com os mesmos dois meses usados para o teste final. 

## 6. Responsabilidades propostas (não há responsáveis contratados)

- **Dados/Analytics:** integridade, documentação de origem, métricas, explicabilidade, validação independente e alerta.
- **Produto/Pagamentos:** investigação de jornada e causa, hipótese, priorização, impacto financeiro e decisões de produto.
- **CRM:** estudo de relevância, privacidade, preferência e capacidade; sem contato automático pelo modelo.
- **Risco/Segurança/Privacidade:** veto a usos inadequados, proteção contra incentivos ao crédito, verificação de regras e tratamento de incidentes.
- **Gestão:** decidir se vale financiar experimento prospectivo, comparar benefício incremental e custo; manter bloqueio enquanto não houver evidência operacional.

## 7. Escopo da decisão

O protótipo não trata recuperação de pagamento do episódio corrente nem prevê efeito incremental da campanha. O resultado financeiro da fase 6 continua sendo uma simulação independente. O modelo não pode converter volume não confirmado, ausência de compra ou escore em receita perdida. A decisão de implantação exige dados realistas, validade temporal e calibração atual, avaliação de vieses e riscos, análise de custo-benefício e experimento controlado aprovado.

## 8. Resultados do 07C — ensaio local, a confirmar no Databricks

### Interpretabilidade

Queda média da AP na validação (10 permutações dentro de cada mês; AP original 0,28873):

| Variável/família | Queda média da AP |
|---|---:|
| Família confirmações, recência e valor | 0,10673 |
| Família inícios, fricções e canal | 0,06827 |
| Recência da confirmação | 0,06184 |
| Episódios inicialmente recusados em 30d | 0,03461 |
| Confirmações em 90d | 0,02173 |
| Recusas investigáveis em 30d | 0,01877 |
| Episódios iniciados em 90d | 0,01795 |

Permutar uma variável pode produzir combinações impossíveis; permutar famílias conjuntamente preserva relações internas, mas não todas as relações cruzadas. Importâncias não são aditivas, não são efeitos causais e não determinam direção da associação. O desvio das 10 permutações mede variabilidade daquela perturbação, não intervalo de confiança. Canal online teve queda média levemente negativa (-0,00063); isso não autoriza removê-lo com base no teste.

### Monitoramento

| Referência | Taxa observada | Probabilidade média | Diferença | ECE |
|---|---:|---:|---:|---:|
| Setembro (validação) | 14,19% | 13,08% | -1,12pp | 1,20pp |
| Outubro (validação) | 12,77% | 13,23% | +0,46pp | 1,40pp |
| Novembro (teste) | 9,14% | 12,73% | +3,59pp | 3,68pp |
| Dezembro (teste) | 8,31% | 11,53% | +3,22pp | 3,51pp |

ECE: erro de calibração esperado ponderado pela amostra, em dez faixas fixas de probabilidade. Nov/dez em alerta pela regra ilustrativa. PSI de variáveis ancorado no treino; escore ancorado na validação fora do treino, comparado somente nos meses de teste. Setembro/outubro: 13 indicadores estáveis em cada mês. Novembro: 14 estáveis (máximo 0,0119). Dezembro: 10 estáveis e 4 em atenção (máximo 0,1305), nenhum PSI >=0,25. Calibração pode deteriorar mesmo quando PSI é baixo; não substituir monitoramento de desempenho por PSI.

### Valor analítico da complexidade

| Capacidade mensal | Selecionados no teste | Casos nas árvores | Casos na recência | Ganho absoluto | Ganho de precisão |
|---|---:|---:|---:|---:|---:|
| 5% (exploração) | 408 | 120 | 116 | 4 | +0,98pp |
| 10% (critério original) | 816 | 193 | 191 | 2 | +0,25pp |
| 20% (exploração) | 1.630 | 322 | 311 | 11 | +0,67pp |

No recorte original de 10%, há sobreposição de 529 observações e 287 exclusivas em cada lista. IC percentil 95% de diferença de precisão (listas fixas, 500 réplicas por cliente): -1,8409 a +2,4397pp. Ganho observado de 0,2454 casos por mil observações (IC -1,9713 a +2,4548). Não é evidência de superioridade de uma política de contato; não escolher 5% ou 20% usando estes resultados.

No teste, dentre 1.756 observações com recusa investigável anterior, 74 ficaram sem nova compra; a precisão global de 10% não implica que este segmento se beneficie de intervenção. O modelo selecionou 56 observações neste grupo (7 positivas) versus 79 (12 positivas) pela recência. Na faixa com recusa não investigável anterior (362 observações), o modelo tem AP 0,6170 e a recência 0,6783. Os recortes são exclusivos por precedência, não relações causais; nenhuma fila de CRM pode derivar deles.

### Decisão

**Preferir recência como referência simples de priorização no ensaio de 10%, sem liberação de uso operacional.** Manter árvores como protótipo analítico para diagnóstico/estudo, pois melhorou AP global e Brier, mas a melhoria na região de capacidade é pequena e incerta, com calibração em alerta. O custo e o benefício incremental reais são desconhecidos. Próximo passo, se houver autorização no futuro: validação prospectiva em nova janela, revisão independente e experimento com proteções; não recalibrar nem retunar na amostra de teste já conhecida.

Nota de evidência: as 49 verificações do 07C passaram em reprodução local com SQL adaptado; Spark/Delta e as tabelas do 07C ainda precisam da execução no ambiente Databricks do projeto.
