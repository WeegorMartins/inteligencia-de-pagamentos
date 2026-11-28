# Produto analítico — especificação da interface executiva
**Projeto:** Inteligência de Pagamentos e Recuperação de Receita  
**Responsável pelo case:** Weegor Martins Lucio  
**Versão:** 1.0 | 26/11/2026 | Dados sintéticos, ano de 2025 UTC

## 1. Decisão de produto

Uma única interface de apoio à decisão de um emissor de cartão, com navegação orientada à pergunta do usuário, e não à arquitetura técnica. A camada Gold passou por 11 etapas aprovadas entre diagnóstico e governança. A interface consome um pacote de agregados exportado do Databricks; não usa credencial, API paga, consulta ao banco original, dados pessoais, dispositivo de contato ou modelo binário. O pacote é um retrato de referência, não uma conexão em tempo real.

### Usuários e resultados esperados

| Usuário | Pergunta de negócio | Decisão apoiada |
|---|---|---|
| Gestor de Pagamentos | Onde estão as recusas e o volume sem aprovação, considerando janela madura? | Investigar motivos, canais, horários e jornadas |
| Product Manager / Product Owner | Qual frente de produto merece investigação e qual hipótese validar? | Organizar carteira de ações, evidência, dependência e restrição |
| CRM / Customer Intelligence | Qual população apareceu nos recortes de fricção, recorrência e elegibilidade hipotética? | Planejar estudos e avaliar as proteções, sem disparar contato |
| Finanças / Business Analytics | Como se distribuem volume líquido, receita, custos, perdas e contribuição? | Diferenciar valor solicitado de receita; analisar cenários condicionais |
| Dados / Ciência de Dados | O modelo oferece ganho adicional suficiente e está estável? | Comparar referências, acompanhar calibração e manter bloqueio |

## 2. Estrutura visual e interação

Proposta de composição: painel responsivo, visual executivo, fundo claro, tipografia legível e contraste acessível. Cores consistentes: verde apenas para aprovação estrutural e resultados favoráveis claramente rotulados; âmbar para atenção; vermelho para bloqueios/alertas. Nada que pareça sistema bancário funcional ou plataforma de disparo.

| Página | Entregas |
|---|---|
| **Visão executiva** | KPIs de tentativas, episódios, aprovação por tentativa, recuperação espontânea por episódio, volume sem aprovação madura, contribuição observada; funil com recortes em unidades explícitas; decisões de não liberar piloto e usar recência apenas como referência analítica |
| **Diagnóstico e fricções** | Evolução mensal de decisões e recuperações; comparação presencial/online, taxa padronizada anual; motivos e volume solicitado; mapa de dia da semana/hora UTC com denominadores e sinal de suporte |
| **Clientes e recorrência** | Segmentos retrospectivos mutuamente exclusivos e métricas; coortes maduras por decisão inicial e uso anterior; imaturos e base reduzida, sem inferência de churn |
| **Oportunidades de Produto** | Sete regras, rotas por frente, posição dentro de frente permitida, motivo, dimensão, responsável proposto, ação, indicador, restrições, evidência; separar segurança/financeiro sem ordem comercial |
| **CRM e experimento** | Universo de episódios, elegibilidade hipotética, índices únicos maduros, exclusões por precedência, estratos e alocação retrospectiva; referência conjunta, dimensionamento ilustrativo, indicadores reais indisponíveis, ausência de contato |
| **Finanças e simulação** | Receita líquida, custos, perdas, contribuição histórica; cenários artificiais com saldo por mil índices, intervalo ilustrativo, expectativa, critério e ponto de equilíbrio; comparar cenários e sensibilidade, não informar ROI realizado |
| **Inteligência preditiva** | Comparação de modelos, resultado no teste congelado, importância na validação, mudança de distribuição/calibração, capacidade de 5/10/20% e incerteza, diferenças frente à recência; uso operacional bloqueado |
| **Metodologia e qualidade** | Definições, limites de dados sintéticos, janela exclusiva, unidade, procedência, cadeia de 11 etapas Gold, 44 tabelas de origem e 693 verificações rastreadas até Fase 7 (incluindo verificações repetidas entre escalas), versão e integridade do pacote |

Filtros devem ter escopo local explícito, e nunca parecer que uma seleção filtra métricas de grão incompatível. Exemplo: mês altera séries e indicadores mensais onde existe grão mensal; carteira de prioridades e padronização anual mantêm referência 2025 e rótulo anual. Canal restringe fricções por canal, não contribuição financeira, CRM ou escore global sem dados correspondentes. Segmentos e coortes têm denominadores próprios. Cenário seleciona premissas de simulação, não muda história observada. Capacidade 5/20% é exploração retrospectiva, 10% referência congelada. Nunca somar clientes distintos entre motivos, períodos ou recortes sobrepostos. Exibir unidade e população no rótulo, não apenas em nota oculta.

## 3. Definições mínimas dos indicadores

| Métrica | Cálculo/unidade | Cuidado |
|---|---|---|
| Aprovação por tentativa | aprovadas / (aprovadas + recusadas) | Exclui indeterminadas; tentativa deduplicada |
| Aprovação inicial | episódios aprovados inicialmente / decisões iniciais definidas | Uma compra estimada, não uma tentativa |
| Recuperação em 7d | episódios inicialmente recusados com aprovação em 7d / recusas com janela de 7d madura | Recuperação espontânea observada; não eficácia de campanha |
| Confirmação em 7d | confirmação em 7d / mesma base madura | Pode ser menor que aprovação; reversões posteriores possíveis |
| Volume sem aprovação em 7d | soma de valor solicitado dos episódios maduros sem aprovação | Não é receita perdida, saldo devedor, recuperação esperada ou elegibilidade |
| Volume investigável | subconjunto de volume acima por motivo classificado como investigável | Pode incluir restrição financeira; não autoriza contato |
| Volume líquido | confirmações menos reversões, pelo mês do evento financeiro | Não misturar com mês de início do episódio sem ressalva |
| Receita líquida e contribuição | receita assinada; contribuição = receita líquida menos custos e perdas | Valores observados sintéticos |
| Recorrência observada | compradores de nova compra distinta confirmada em 30d / coortes com maturação | Não implica retenção, efeito da recusa ou churn |
| Elegibilidade hipotética | episódios sob regras da fase 6; primeiro por cliente; janela de 30d madura | Unidades distintas; conversão não é execução ou consentimento |
| Incremento simulado | diferença de contribuição líquida estratificada, R$/mil índices | Premissas artificiais, sem impacto real; IC normal ilustrativo |
| AP / AUC ROC / Brier | métricas originais 07B sobre observações cliente-data | Maior AP/AUC, menor Brier; não é validação externa |
| Lift 10% | precisão dos 10% maiores escores mensais / prevalência | Não é ganho frente à regra de recência |
| Calibração | probabilidade média − taxa observada; ECE em 10 faixas | Alerta não normativo; maturidade do rótulo |
| PSI | mudança de distribuição frente à referência ancorada | Limiares ilustrativos, não teste causal |
| Diferença de capacidade | quantidade de positivos capturados nas duas listas de igual tamanho | Não é receita ou efeito de contato; IC por cliente |

Taxas agregadas devem ser recalculadas a partir da soma dos numeradores e denominadores da população compatível; não calcular média simples de percentuais mensais. Valores monetários persistidos em centavos, convertidos para BRL na exibição. Nulo = indisponível, jamais zero. Diferenciar percentuais e pontos percentuais.

## 4. Contrato de dados 08A

O notebook `08A_pacote_interface_executiva.py` revalida a cadeia de manifestos e 492 verificações das 11 etapas Gold, consolida 29 seções de dados e uma seção de metadados. A tabela `workspace.pagamentos_gold.pacote_interface_pagamentos_escala_5000` contém **somente agregados**, um registro por linha JSON, em seis campos:

- `versao`: PAINEL_PAGAMENTOS_V1.
- `secao`: nome estável do domínio, 30 seções.
- `ordem`: ordem inteira dentro da seção, começando em 1.
- `registro_json`: objeto JSON canônico, UTF-8, nomes de campos explícitos.
- `sha256_registro`: digest SHA-256 do texto exato de registro_json.
- `sha256_pacote`: digest de versão + LF + linhas secao|ordem|sha256_registro em ordem de seção/ordem, delimitadas por LF.

Hash é verificação de integridade, não assinatura/autenticidade, anonimização ou controle de acesso. A interface deve validar hashes antes de consumir e exibir versão. Nomes de tabelas/execuções internos, IDs de cliente, cartão, episódio, tentativa, estabelecimento e binário não são parte do pacote. O único identificador exportado é regra_id, rótulo de regra fixo de produto, não entidade pessoal.

| Domínio | Seções exatas |
|---|---|
| Visão e pagamentos | metadados, resumo, autorizacoes_mensais, episodios_mensais, financeiro_mensal |
| Fricções | friccoes_mensais_canal, friccoes_canal, friccoes_motivo_canal, friccoes_horario_canal |
| Clientes e Produto | segmentos, coortes_mensais, coortes_uso_anterior, prioridades |
| CRM | crm_elegibilidade, crm_estratos, crm_equilibrio, crm_historico, crm_dimensionamento, crm_simulacao, crm_sensibilidade, crm_protecoes |
| IA e governança | ml_modelos, ml_importancia, ml_monitoramento, ml_psi, ml_capacidade, ml_incerteza, ml_incerteza_capacidade, ml_friccao, ml_governanca |

## 5. Aceitação e publicação

08A: notebook executado com marcador estrutural aprovado, reconciliações, inventário de seções e SHA-256. Exportar CSV integral diretamente da última tabela, sem abrir/reescrever em planilha. 
08B: produzir interface navegável consumindo os bytes reais exportados; validar integridade, formato, totais, gráficos, filtros, escopo, estados vazios, acessibilidade e ausência de microdados. Preferência inicial por artefato HTML autônomo, sem serviço pago ou dependência de rede, para abrir no navegador e incluir no repositório. A visualização não é sistema em produção. 
08C: critérios de aceitação e revisão executiva, roteiro de demonstração e ajustes. Somente publicar depois de auditoria geral, versão do repositório e autorização do usuário. Nenhum contato, operação financeira, campanha ou divulgação externa é executado aqui.
