# Inteligência de Pagamentos e Recuperação de Receita
## Parecer financeiro | Fase 9
**Weegor Martins Lucio — projeto de portfólio**  
**Base:** janeiro a dezembro de 2025 (UTC), dados sintéticos.  
**Decisão:** não liberar piloto CRM; manter a hipótese sob investigação.

### Contexto e decisão

A análise distingue o montante solicitado, a oportunidade de investigação e a contribuição financeira. A base registra R$ 3.031.049,00 solicitados em episódios com recusa inicial, janela madura de sete dias e sem aprovação nesse intervalo. Entre esses episódios, R$ 2.177.757,00 correspondem a motivos investigáveis. Nenhum dos dois valores é receita perdida, recuperável, incremental ou elegível para comunicação. A contribuição líquida observada de R$ 165.716,11 refere-se ao conjunto de pagamentos contabilizados em 2025, não ao impacto de uma campanha.

A hipótese de orientação para desbloqueio de cartão é específica e subordinada à política sintética de elegibilidade: 1.046 índices selecionados, dos quais 1.038 maduros em 30 dias. O desenho retrospectivo distribuiu 519 clientes em cada grupo. A referência histórica conjunta tem apenas seis confirmações do episódio índice em sete dias (0,58%) e R$ 5,06 de contribuição do episódio índice em 30 dias. Não houve intervenção, nem se pode medir efeito causal.

### Modelo econômico

A unidade de decisão é a **contribuição líquida incremental esperada por 1.000 índices atribuídos ao tratamento**, com uma confirmação adicional hipotética condicionada à ausência de aprovação histórica em 30 dias. A receita da compra adicional é modelada pela tarifa sintética de 1,2%; o custo financeiro, por 0,25% mais R$ 0,08; o cálculo original usa centavos truncados. A reversão de 2,5% e a perda integral são eventos mutuamente exclusivos, e o custo financeiro permanece mesmo em caso de reversão. Não se supõe mudança na recorrência de compras distintas.

A planilha parte dos valores esperados exportados no 06C e recupera dois coeficientes agregados pela diferença entre as sensibilidades de perda de 0,2% e 1,0%. Isso preserva o arredondamento e a composição da base original sem inventar microdados ou estimar uma nova tarifa. Denote resposta condicional por r, probabilidade de perda integral por p, custo variável por índice por c, custo fixo incremental por F e índices de tratamento por N:

`Saldo esperado/mil = r × (A − p × B) − 1.000 × (c + F/N)`

- A ≈ R$ 1.541,48: contribuição antes de perdas integrais, líquida de reversão e custo financeiro, por mil índices na hipótese de resposta condicional de 100%.
- B ≈ R$ 176.236,03: exposição à perda integral por mil na mesma hipótese.
- c = R$ 0,20 na simulação original; F = zero no cenário original porque não havia orçamento fixo real. A planilha permite testar F como hipótese adicional.
- N = 519 no cenário original; a planilha permite 1 a 519, sempre sob a composição média original. A alteração de N é uma normalização analítica, não uma nova seleção de clientes.
- Meta gerencial original = R$ 250/mil, equivalente a R$ 0,25 por índice; hipótese de projeto, não padrão de mercado.

### Cenários originais (06C, valores esperados por mil)

| Cenário | Resposta condicional | Perda integral | Saldo esperado |
|---|---:|---:|---:|
| Placebo histórico, sem intervenção | 0% | 0% | R$ 0,00 |
| Sem resposta | 0% | 0,2% | -R$ 200,00 |
| Resposta baixa | 3% | 0,2% | -R$ 164,33 |
| Resposta intermediária | 10% | 0,2% | -R$ 81,10 |
| Resposta elevada | 25% | 0,2% | R$ 97,25 |
| Estresse de perdas | 25% | 1,0% | -R$ 255,22 |

Nenhum cenário original atingiu o critério financeiro simulado: saldo realizado superior à meta e limite inferior do IC95% positivo. No cenário de 25%, a realização de semente fixa foi R$ 172,92/mil (IC normal ilustrativo R$ 71,68 a R$ 274,16), abaixo da meta. A reamostragem para 519 por grupo teve 9% das réplicas atendendo ao critério; para 1.038 por grupo, 3,6%. Essas frequências de hipóteses artificiais não são potência validada nem probabilidade de sucesso de uma campanha real.

### Sensibilidade e orçamento de uma coorte

No cenário de resposta de 25%, perda de 0,2% e sem custo fixo, os 519 índices de tratamento representam saldo líquido esperado de R$ 50,47, depois de R$ 103,80 de custo de intervenção variável. R$ 50,47 é também o limite algébrico de custo fixo incremental para equilíbrio nesse cenário específico. Ao incluir R$ 100 de custo fixo hipotético, o saldo esperado da coorte cai a -R$ 49,53.

O equilíbrio sem custo fixo requer resposta condicional de 16,82%; a meta requer 37,85%. Com resposta de 25%, a perda integral máxima de equilíbrio é aproximadamente 0,42%, mantidas as demais premissas. Sob perda de 1,0%, aumentar a resposta não resolve a margem marginal negativa. A planilha testa conjuntamente resposta, perda e custos em uma matriz de 63 combinações. Não anualizar os resultados: faltam população prospectiva, custos reais, recorrência de demanda, estabilidade da composição e efeitos medidos.

### Riscos e recomendação executiva

| Risco | Ação antes de qualquer piloto |
|---|---|
| Perdas, reversões e custos tardios | Finanças e Riscos: reconciliar eventos reais, estabelecer horizonte adequado e validar economia unitária e orçamento. |
| Redução de controles de segurança | Produto e Segurança: investigar a jornada oficial, preservar supressões e revalidar estado e permissão na oportunidade de envio. |
| Intervenção ineficaz ou intrusiva | CRM e Privacidade: validar preferências, permissões e canais; estabelecer critérios de interrupção e monitorar reclamações e descadastros. |
| Base rarefeita, incerteza e seleção | Dados: dimensionar prospectivamente, registrar critérios, atribuir aleatoriamente e medir por intenção de tratar; preservar o controle. |
| Extrapolação de valores solicitados | Finanças e Produto: separar volume, receita, contribuição e efeito incremental; não converter fricção investigável em previsão de retorno. |

**Parecer:** não liberar a operação nem flexibilizar segurança. A prioridade é investigar a jornada de desbloqueio e, separadamente, a autenticação de pagamentos, validar premissas com Dados, Produto, Riscos, CRM e Finanças e só então reconsiderar desenho e custo de um piloto prospectivo. A meta financeira é condição necessária, não suficiente.

### Evidências e rastreabilidade

- 06A: política de elegibilidade hipotética; 06B: atribuição e referência histórica; 06C: cenários, efeitos potenciais artificiais e reamostragem.
- Pacote agregado 08A, versão PAINEL_PAGAMENTOS_V1: 30 seções e 325 registros; SHA-256 lógico `91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb`.
- Artefato complementar: `09A_modelo_economico_pagamentos.xlsx`, com premissas editáveis, fórmulas, sensibilidade e evidências preservadas. O modelo não acessa registros individuais e não simula contatos reais.
- Limitações: dados sintéticos, custos fixos hipotéticos, relações lineares condicionadas à composição original, eventos raros, perda assimétrica, ausência de validação de mercado e autorização operacional.
