# Protocolo proposto — orientação de desbloqueio do cartão

**Projeto independente | PILOTO_DESBLOQUEIO_V1 | 26/11/2026**

**Status:** desenho de experimento e atribuição retrospectiva em dados sintéticos. Nenhuma campanha foi realizada. Não é autorização de uso operacional nem evidência de tratamento real.

## 1. Decisão de negócio

Avaliar se uma orientação, enviada por um canal permitido em uma jornada oficial autenticada, aumenta a contribuição líquida do emissor associada ao episódio índice de cartão não desbloqueado, sem comprometer controles de risco. A hipótese de renovação segue pendente de validação; não integra este piloto. 

- **Unidade de atribuição e análise:** cliente, com um único primeiro episódio elegível na política CRM_SINTETICO_V1.
- **Momento de elegibilidade:** instante da primeira recusa; usar estado de todos os cartões, preferências vigentes, segurança e histórico anterior. Não usar desfechos futuros. No piloto real, revalidar imediatamente antes do envio; suprimir se recuperado, se houver mudança de estado, risco, preferência, impedimento de frequência ou outro veto.
- **Amostra retrospectiva ilustrativa:** 1.038 índices maduros em 30 dias, dentre 1.046 elegíveis selecionados. Excluir os oito imaturos apenas do exercício de acompanhamento, não classificá-los como fracasso. Não utilizar esse número como estimativa de alcance real.
- **Controle:** experiência habitual, sem a orientação adicional investigada; não retirar atendimento, notificações necessárias ou controles de segurança.
- **Tratamento:** proposta de uma orientação sobre o desbloqueio pelo fluxo oficial autenticado, sem desbloqueio automático, aumento de limite, coleta de credenciais ou incentivo a novas tentativas indiscriminadas. Canal APP preferencialmente quando permitido; EMAIL apenas se permitido e APP não permitido. Uma única orientação adicional por cliente no desenho; não há contato na simulação.
- **Mensagem conceitual (não enviada):** “Seu cartão ainda precisa ser desbloqueado. Consulte as orientações disponíveis no aplicativo oficial para verificar como continuar. Não compartilhe senhas ou códigos.” Sujeita a revisão de Segurança, Jurídico, Atendimento, Produto e CRM.

## 2. Atribuição

O notebook 06B fixa a semente 20261126_V1, ordena o hash SHA-256 de semente e ID de cliente dentro de cada estrato (canal APP/EMAIL × uso nos 30 dias anteriores) e separa os grupos quase pela metade. Alterna a vaga adicional entre estratos ímpares, para 519 por grupo. A seleção e a atribuição não consultam resultados históricos posteriores ao índice.

Na operação real, utilizar atribuição aleatória centralizada e prospectiva por cliente no momento de entrada, com blocos por estrato, registro imutável e ocultação da próxima atribuição para evitar escolha de grupos; não depender de conhecer a amostra futura. Monitorar desvio da proporção planejada, exclusões e contaminação. Não repetir sorteio até obter desfechos favoráveis. O sorteio retrospectivo do notebook é apenas uma demonstração de desenho, não cria tratamento real.

## 3. Indicadores e hipótese

| Indicador | Definição | Papel |
|---|---|---|
| Contribuição líquida incremental por mil índices | 1.000 × (contribuição média líquida do tratamento − controle), em BRL; contribuir com todos os clientes atribuídos | Principal |
| Aprovação recuperada em 7d | Aprovação vinculada à compra índice em (t0,t0+7d] / clientes atribuídos | Secundário |
| Confirmação recuperada em 7d | Confirmação financeira vinculada à compra índice em (t0,t0+7d] / clientes atribuídos | Secundário |
| Recorrência em 30d | Cliente com nova compra distinta iniciada após t0 e confirmada em (t0,t0+30d] / clientes atribuídos | Secundário |
| Volume líquido do índice | Confirmações menos reversões em (t0,t0+30d], em BRL | Diagnóstico; não equivale a receita |
| Proteções | Violações de elegibilidade e segurança, reclamações, descadastro, contatos e perdas | Condição de segurança |

Contribuição por índice = receitas financeiras assinadas − custos − perdas − custo incremental de intervenção. Apenas registros financeiros atribuídos ao episódio índice e observados em (t0,t0+30d]. A alocação de eventos é baseada em vínculos estimados, não em prova de identidade de uma compra real. Uma compra distinta não entra na contribuição principal; seu comportamento é analisado separadamente. Valores mantidos em centavos antes da apresentação. Reversões e perdas posteriores à janela não entram no indicador de 30d: em implantação real definir acompanhamento adicional de perdas tardias/estornos, mesmo em clientes que não recuperaram em 7d.

Premissa inicial de custo: **R$ 0,20 por cliente atribuído ao tratamento**, incluído em intenção de tratar (proxy conservadora; não custo contratado). No piloto real separar custo fixo, variável, entrega, atendimento e operação; manter registro de custos sem duplicidade. Meta decisória ilustrativa: **R$ 0,25 de contribuição líquida adicional por índice** (R$ 250 por mil), já descontado o custo. A meta deverá ser revisada com Finanças antes de uma implantação real. Não é previsão nem compromisso.

Hipótese principal bilateral: diferença de contribuição média líquida entre grupos igual a zero vs. diferente de zero. Só recomendar avanço se, conjuntamente, estimativa positiva superar a meta gerencial, limite inferior do IC95% for positivo, qualidade/segurança forem aprovadas e houver justificativa econômica. Uma diferença negativa, incerta, amostra insuficiente ou proteção indisponível não autoriza implantação. Indicadores secundários são exploratórios, sem seleção retroativa de métrica vencedora.

## 4. Planejamento amostral e análise

- Alfa bilateral 5%, poder 80%, divisão aproximada 1:1. O dimensionamento usa a referência histórica agrupada de todos os índices, não resultados por braço. Aproximação normal para proporções e diferença de médias, hipótese de variância igual para cálculo de planejamento; efeitos-alvo são cenários, não estimativas.
- A confirmação histórica em 7d é extremamente rara no cenário sintético. A contribuição histórica tem massa em zero e a variância sob tratamento pode mudar. A regra diagnóstica do notebook marca como **não conclusivas** fórmulas com menos de 10 eventos/não eventos esperados por grupo (binárias) ou menos de 20 contribuições não nulas esperadas por grupo (financeira). Os valores teóricos permanecem visíveis e a coluna de suficiência fica nula. Esses limites são heurísticos, não garantia de validade. Não aprovar amostra financeira por uma fórmula com variância histórica artificialmente baixa.
- Antes de um piloto real, revisar custos, distribuição e frequências de base, simular poder sob diferentes efeitos, custos e variâncias possíveis, confirmar capacidade operacional e obter validação de metodologia.
- Na análise proposta, manter cada cliente no grupo original (intenção de tratar), mesmo se a orientação não for entregue por veto posterior. Usar diferença de médias/percentuais estratificada com pesos n_estrato/N do universo sorteado; estimar IC95% com variância dentro de estrato, amostra pequena e eventos raros limitando interpretação. Comparação não ajustada como sensibilidade; simulação explícita de efeitos e placebo histórico são ilustrações, nunca impacto realizado.
- Não interromper ou ampliar o experimento porque um indicador de eficácia cruzou um limiar em monitoramento informal. Registrar data final, perdas tardias, contaminação, falhas de execução e qualquer exclusão. Veto de segurança prevalece e pode interromper o piloto real.

## 5. Governança e proteções

Não há reclamações, descadastro decorrente de campanha, entregabilidade ou custo real na base sintética. Reportar essas métricas como indisponíveis, não como zero observado; não liberar o piloto com base em métricas ausentes. Violações de elegibilidade devem ser zero em testes de política; nenhuma ação ou contato real autorizado. Em eventual implementação, obrigatória aprovação de Segurança/Riscos, privacidade/base legal, limites de frequência, opt-out, capacidade de atendimento, autenticação e aferição de perdas e reclamações. Qualquer contato proibido ou flexibilização indevida interrompe execução e exige investigação. Limiares aceitáveis de reclamações/perdas a pactuar previamente pelos responsáveis; não inventar tolerâncias de mercado.

## 6. Responsabilidades propostas

| Responsável | Entrega/decisão |
|---|---|
| Produto/Pagamentos | Definir hipótese, fluxo oficial, critérios de decisão e plano de entrega |
| CRM | Validar canal, conteúdo, supressões e frequência |
| Analytics | Elegibilidade temporal, atribuição, amostra e relatório sem viés |
| Finanças | Custos, contribuição, cenários e meta econômica |
| Riscos e Segurança | Veto de qualquer ação indevida, monitoramento de perdas |
| Privacidade e Atendimento | Base legal, preferências, direitos, reclamações e resposta |

Todos os números da execução são oriundos de dados sintéticos. Nenhuma campanha ou experimento ocorreu; nenhuma afirmação causal ou financeira real se sustenta neste estágio.
