# Estudo de caso | decisões e evidências

**Problema.** Um emissor fictício quer entender recusas nas solicitações de pagamento observadas e decidir onde investigar, sem confundir aprovação inicial, recuperação espontânea, confirmação financeira e efeito incremental de uma ação.

**Abordagem.** Simulação transacional de 2025; arquitetura em camadas; deduplicação e reconstrução heurística de episódios; funil por tentativa e episódio; coortes e segmentação; carteira de ações por responsável; elegibilidade hipotética no instante índice; desenho experimental, simulação econômica, comparação de modelos e interface de apoio à decisão.

## 1. Onde está a fricção?

Das 164.279 tentativas deduplicadas (166.248 linhas brutas), 140.695 aprovaram, 22.407 foram recusadas e 1.177 foram indeterminadas. A aprovação de 86,26% usa apenas decisões definidas. As tentativas foram reconstruídas em 158.361 episódios: 19.655 começaram com recusa, 19.121 tinham janela madura de sete dias, 3.051 recuperaram por autorização e 2.980 por confirmação. Permaneceram sem aprovação na janela 16.070 episódios, com R$ 3.031.049 solicitados. Em 11.178 deles, o motivo é classificado como investigável (R$ 2.177.757).

Essa diferença de grão impede dupla contagem de tentativas e comunicação enganosa de volume como perda financeira. A regra de vínculo por atributos observáveis foi perfeita ante a verdade da escala sintética na janela de 48h, mas obteve F1 de 40% nos dez cenários adversariais. O resultado é uma aproximação analítica, não identificação infalível de compras.

## 2. Onde investigar primeiro?

| Frente | Evidência do pacote 08A | Decisão |
|---|---|---|
| Orientação CRM — desbloqueio | 5.447 episódios investigáveis / R$ 969.455 | Investigar fluxo oficial; só testar após elegibilidade, segurança e viabilidade |
| Produto — autenticação | 747 episódios investigáveis / R$ 146.253 | Instrumentar etapa e mensagens; preservar autenticação |
| Produto/Operações — falhas técnicas | 675 episódios / R$ 126.043 | Investigar causa por canal, dia, horário e estabelecimento |
| Restrição financeira | 4.309 episódios / R$ 936.006 investigáveis | Entender clareza da informação; fora do piloto comercial |
| Renovação e segurança | Motivos separados na carteira | Renovação exige validação adicional; bloqueios não recebem posição comercial |

O volume investigável é uma regra descritiva mais ampla que CRM e inclui restrição financeira. A ordenação é específica de cada frente; não é um ranking geral de retorno, e esforço ainda não foi estimado com equipes reais.

## 3. Cliente, coortes e hipótese de intervenção

Entre 4.996 clientes com índice observado desde fevereiro, 4.979 têm janela de 30 dias madura. A nova compra confirmada distinta aparece em 3.151/3.682 (85,58%) após índice aprovado e 522/1.297 (40,25%) após recusado. As faixas de uso anterior têm composições distintas e a comparação não identifica efeito da recusa.

O piloto hipotético foi restringido a orientação de desbloqueio em fluxo oficial. As supressões precedem a seleção: estado de cartão, sinal de segurança em qualquer cartão, histórico e preferências, entre outras condições. Dos 4.538 episódios elegíveis para simulação, foram selecionados 1.046 índices de clientes, 1.038 maduros; só seis confirmações espontâneas em 7 dias (0,58%). A atribuição retrospectiva 519/519 é uma demonstração do desenho; não houve tratamento real. Não confundir os episódios com clientes nem preferência sintética com autorização legal.

## 4. Economia e decisão

O modelo paramétrico compara uma contribuição adicional esperada com a tarifa, o custo financeiro, a reversão, as perdas e o custo da intervenção. Na premissa de resposta condicional de 25%, perda de 0,2% e custo variável por índice de R$ 0,20, o saldo esperado é R$ 97,25/mil. Exige resposta de 16,82% para equilíbrio e 37,85% para a meta de R$ 250/mil. Sob perda de 1%, o saldo esperado fica em −R$ 255,22/mil. Um custo fixo hipotético de R$ 100 na coorte de 519 reduz o saldo de R$ 50,47 a −R$ 49,53.

Conclusão: nenhum cenário original atingiu o critério financeiro simulado. Não financiar piloto com base apenas em um cenário artificial favorável; validar custos reais e horizonte de perdas, dimensionar experimento prospectivo e manter controles de proteção.

## 5. Inteligência preditiva: quando a complexidade compensa?

Alvo: ausência de nova compra distinta confirmada em 30 dias, não churn, crédito ou propensão de tratamento. A base considera clientes com confirmação nos 60 dias anteriores à data de referência; tem 33.832 observações cliente-data, 13 variáveis estritamente históricas e divisão temporal treino (abr–ago), validação (set–out) e teste (nov–dez). A validação escolheu árvores de gradiente. No teste de 8.150 observações, AP 0,2372 vs 0,1907 e ROC AUC 0,7436 vs 0,6849 mostram melhora em métricas agregadas sobre recência; Brier 0,07523 vs 0,07834. Mas a capacidade fixa mensal de 10% captura somente dois positivos adicionais (193 vs 191), com intervalo incluindo zero e alertas de calibração. A decisão é preferir recência como referência analítica e não liberar o protótipo.

## 6. Entrega

Interface com oito áreas (diagnóstico, clientes, produto, CRM, finanças, previsão, governança e visão executiva), 45 tabelas Gold, registro de 745 verificações rastreadas, contrato de exportação e planilha de cenários. Cada conclusão remete à base, às fórmulas e aos notebooks. A auditoria estrutural e o ensaio isolado de estabilidade foram reportados aprovados; consulte a [auditoria pré-publicação](auditoria_pre_publicacao.md).

**Natureza:** dados, premissas e resultados sintéticos; nenhum resultado corporativo real, contato, causalidade, receita recuperada ou liberação operacional.
