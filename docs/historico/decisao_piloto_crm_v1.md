# Decisão de produto — orientação de desbloqueio de cartão

**Status:** recomendação preliminar baseada em ensaio local de dados sintéticos; aguarda reprodução do 06C no Databricks. Nenhum contato foi realizado nem existe resultado de campanha real.

## Recomendação

**Não liberar a intervenção para operação.** Manter a hipótese de orientação como candidata a investigação. Priorizar a validação da jornada oficial, das condições de desbloqueio e da economia unitária. A confirmação espontânea do episódio original é rara, e não há dados operacionais de entrega, reclamações, descadastro ou custo real. O projeto não deve flexibilizar controles de risco para melhorar um indicador de aprovação.

## Evidência já confirmada no Databricks (06A e 06B)

- 1.046 clientes satisfazem a política hipotética de elegibilidade no evento inicial; 1.038 têm janela madura de 30 dias.
- Atribuição retrospectiva para demonstração: 519 em cada grupo, com equilíbrio por quatro estratos de canal e histórico de uso.
- A referência conjunta tem apenas 6 confirmações do episódio índice em sete dias (0,58%), 440 clientes com outra compra confirmada em 30 dias (42,39%) e R$ 5,06 de contribuição do episódio índice contabilizada em 30 dias. Não são resultados de tratamento ou controle.
- O tamanho amostral teórico de confirmação e contribuição é não conclusivo pela escassez de eventos; cifras de fórmulas normais não autorizam declarar suficiência.

## Resultado do modelo financeiro (ensaio local de 06C)

Resposta adicional é uma hipótese condicional aos episódios índice que não tiveram aprovação em até 30 dias. Os cenários introduzem uma confirmação hipotética em sete dias; a receita, o custo e as perdas dessa compra são contabilizados em centavos. O indicador primário é contribuição líquida incremental por 1.000 índices, descontando R$ 0,20 hipotéticos por cliente atribuído ao tratamento. A meta gerencial ilustrativa é R$ 250/1.000, não faturamento. Recorrência de compras distintas permanece inalterada no modelo.

| Cenário | Resposta hipotética | Premissa de perda integral em confirmação adicional | Valor esperado líquido por 1.000 (BRL) | Decisão proposta |
|---|---:|---:|---:|---|
| Sem resposta | 0% | 0,2% | -200,00 | Não liberar |
| Resposta baixa | 3% | 0,2% | -164,33 | Não liberar |
| Resposta intermediária | 10% | 0,2% | -81,10 | Não liberar |
| Resposta elevada para sensibilidade | 25% | 0,2% | +97,25 | Abaixo da meta; não liberar |
| Estresse de perdas | 25% | 1,0% | -255,22 | Não liberar |

As hipóteses de receita (1,2%), custo financeiro (0,25% + R$ 0,08), reversão (2,5%) e perdas não provêm de instituição real. No cenário de perda de 0,2%, o ponto de equilíbrio de resposta condicional é 16,82%, e a meta de contribuição líquida exige 37,85%. Essas taxas não são previsões de adesão nem limites operacionais. No cenário de estresse, a contribuição esperada adicional antes do custo de intervenção torna-se negativa: aumentar a resposta não resolve a margem sob as premissas aplicadas.

### Por que não usar apenas o resultado de uma realização?

No cenário condicional de 25%, a realização sintética com a semente fixa tem saldo de R$ 172,92 por mil índices e intervalo normal ilustrativo de R$ 71,68 a R$ 274,16. O valor esperado das premissas é somente R$ 97,25. Mesmo quando o intervalo ilustrativo fica acima de zero, a meta econômica de R$ 250 não foi atingida. No cenário de estresse, uma realização ainda pode parecer positiva apesar de expectativa negativa. A reamostragem de 500 réplicas por configuração expõe essa variabilidade; a frequência de intervalos positivos não é potência validada de experimento real, especialmente com eventos raros e perdas assimétricas. A comparação histórica sem custo/intervenção é um placebo de atribuição e tem efeito potencial igual a zero por construção.

## Próximos requisitos antes de testar ou liberar em produção

1. Produto: confirmar fluxo oficial de desbloqueio, clareza da comunicação, experiência e viabilidade da intervenção.
2. Riscos/Segurança: aprovar supressões, revalidação no momento de envio, acompanhamento de perdas tardias e critérios de interrupção; nenhum afrouxamento de controle.
3. CRM/Privacidade: validar permissões e base legal, limites de contatos, entregabilidade, descadastro, reclamações e custo.
4. Finanças: validar margem, custo variável e fixo, perdas e meta mínima; simular poder sob distribuição plausível, sem assumir que as taxas artificiais representam o mercado.
5. Analytics: registrar desenho prospectivo, sorteio centralizado, intenção de tratar, critérios fixos e método apropriado à raridade dos resultados. Coletar tamanho amostral suficiente, sem reatribuição ou seleção de cenários após observar os resultados.

Critério de avanço do protocolo: efeito líquido estimado acima da meta, limite inferior do IC95% positivo em teste válido, proteções e viabilidade aprovadas. **A simulação não satisfaz as condições operacionais de avanço.** O valor do projeto está em tornar a decisão auditável, não em prometer recuperação de receita.
