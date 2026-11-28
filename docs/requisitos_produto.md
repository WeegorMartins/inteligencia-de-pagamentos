# Requisitos do produto — versão consolidada

**Produto:** Inteligência de Pagamentos e Recuperação de Receita  
**Objetivo:** apoiar decisões de diagnóstico, investigação, priorização e eventual desenho de piloto de orientação de desbloqueio, sob controles de segurança.  
**Público:** gestores de pagamentos, Produto, CRM, Riscos, Finanças e Dados. Personas e jornada são hipóteses de projeto; não houve entrevistas ou implantação real.

## Decisões e experiência

| Usuário | Pergunta | Funcionalidade |
|---|---|---|
| Pagamentos | Quanto da recusa permanece sem aprovação? | Funil por tentativa/episódio, maturação e diagnóstico por canal/motivo |
| Produto | Qual fricção investigar e com quem? | Carteira de ações por frente, restrição e responsável proposto |
| CRM | Quem seria elegível no instante índice? | Classificação conservadora, seleção e desenho de experimento hipotético |
| Finanças | Qual combinação de resposta, perda e custo sustenta a meta? | Simulação econômica, ponto de equilíbrio, planilha e sensibilidade |
| Riscos | O que precisa permanecer bloqueado? | Regras explícitas, supressões, proteções e liberação bloqueada |
| Dados | O modelo melhora uma decisão de capacidade limitada? | Comparação temporal, métricas, calibração, incerteza e governança |

## Requisitos e critérios de aceite

| ID | Critério verificável | Evidência | Estado |
|---|---|---|---|
| RF01 | Uma tentativa deduplicada por ID lógico; reconciliação financeira e de chaves; avaliação isolada de vínculos | 02–04C, 69+12 na escala, 10 cenários adversariais | Estrutural aprovado; vínculo aproximado |
| RF02 | Separar aprovações, recusas, indeterminadas, canal/mês e motivo; preservar denominadores | 05A/05B, 34/47 verificações | Aprovado em execução reportada; alternativa 05B aprovada isoladamente 34/34 |
| RF03 | Separar recuperação 24h/7d e nova compra distinta 30d; maturação aplicada; nulo não é zero | 04C, 05A, 05C, 05D | Aprovado estrutural |
| RF04 | Prioridade por frente; sem posição comercial para restrição financeira e segurança; estado e preferências no índice | 05E/06A, 60/48 verificações | Hipóteses analíticas, sem autorização |
| RF05 | Um índice por cliente, atribuição estratificada independente do desfecho, 519/519, referência e dimensionamento explícitos | 06B/06C, 35/36 verificações | Desenho/simulação aprovados; sem poder real validado |
| RF06 | Separar volume, receita e contribuição; testar custo, perda, resposta e meta | 05A, 06C, 09A | Aprovado local e no ambiente de abertura do usuário |
| RF07 | Oito áreas navegáveis, filtros locais, reconciliação e hash; sem microdados | 08A/08B, 52 verificações e 62 estados locais | Estrutural aprovado; duas páginas desktop documentadas; aceite visual reportado pelo autor |
| RF08 | Modelagem opcional com referência simples, cortes temporais, escolha antes do teste, avaliação prática e bloqueio | 07A–07C, 32/56/49 verificações | Protótipo estrutural; preferir recência; operação bloqueada |

Requisitos não funcionais: custo adicional zero no escopo construído; sem segredos/API/campanha; exportação independente do workspace; rastreabilidade por código, manifesto e agregado; reprodução documentada. Não foram definidos SLA, latência de produção, escalabilidade ilimitada ou segurança operacional certificada.

## Escopo excluído

Pix, adquirência real, processamento de pagamentos, alteração de limite ou controles antifraude, CRM conectado, disparos, concessão de crédito, score decisório, previsão de efeito de tratamento, dados reais e promessa de retorno. Renovação de cartão permanece condicionada à confirmação de disponibilidade. As regras e taxas do simulador não são parâmetros de mercado.

## Aceite de portfólio

Documentação e código revisados são candidatos à publicação; aceite visual reportado; autorização externa pendente. Critérios: reproduzir resultados ou explicar diferenças materiais, confirmar fontes/limites, preservar bloqueios, superar nota mínima do roteiro (85/100) sem falhas críticas e revisar comunicação. Parecer financeiro atual: não liberar piloto; recomendação preditiva: preferir recência como referência. Consultar [Evolução](evolucao.md).
