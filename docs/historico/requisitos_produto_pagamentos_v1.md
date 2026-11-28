# Inteligência de Pagamentos e Recuperação de Receita
## Documento de requisitos do produto — v1.0
**Status:** especificação proposta para revisão | Projeto independente | Dados sintéticos | Orçamento adicional: R$ 0

### 1. Problema e objetivo
Um emissor fictício de cartões de crédito precisa identificar fricções nas solicitações de autorização observadas, distinguir oportunidades legítimas de recuperação de restrições de segurança, e priorizar intervenções de produto e CRM pelo valor econômico incremental. O produto interno não autoriza pagamentos, altera limites, executa campanhas ou toma decisões de crédito. A pesquisa de usuários é hipotética: não foram realizadas entrevistas com clientes ou gestores reais.

### 2. Usuários e decisões
| Usuário | Decisão | Evidência |
|---|---|---|
| Gestor de pagamentos | Priorizar motivos e canais com maior impacto | Funil por episódio e tentativa, Pareto, evolução temporal |
| Gestor de produto | Priorizar melhorias na jornada | Matriz impacto, esforço, confiança e risco; requisitos |
| Gestor de CRM | Escolher ação e público elegível | Segmentos, exclusões, fila de recomendações e desenho experimental |
| Financeiro | Aprovar ou rejeitar investimento | Margem incremental, custos, cenários, ponto de equilíbrio |
| Riscos | Vetar ações e monitorar proteção | Motivos bloqueados, regras, perdas e reclamações |

### 3. Escopo
Inclui: cartões de crédito de um emissor, solicitações de compra observadas (presencial e digital), recusas, aprovações, reversões, registros de apresentação/liquidação disponíveis no modelo, recuperação em 24h/7d, comportamento em 30d, ações simuladas e experimento. Não inclui Pix, adquirência, chargeback operacional, autorização em tempo real, alteração de regras antifraude, concessão de crédito, integração externa, disparos reais ou dados de empresas anteriores. Estornos/perdas podem ser atributos agregados do resultado financeiro simulado, não uma operação completa de disputas.

### 4. Jornada e unidades analíticas
Solicitação recebida → decisão de autorização (aprovada/recusada/indeterminada) → nova tentativa, se houver → aprovação posterior → confirmação financeira → eventual reversão/estorno. Uma aprovação não garante confirmação financeira. Abandono comercial e pagamento com concorrente não são observáveis pelo emissor. Ausência de nova tentativa observada não significa abandono.
- Tentativa: uma solicitação de autorização lógica, deduplicada por identificador técnico; resposta ausente/indeterminada separada de recusa.
- Episódio: conjunto de tentativas associadas a uma mesma compra no ambiente sintético. Identificador de episódio verdadeiro é reservado à validação; para testar vínculo realista, construir regra por identificador de cliente/cartão, estabelecimento, moeda, valor e janela temporal, sem afirmar equivalência perfeita. Medir precisão e cobertura do vínculo contra o identificador sintético; publicar limitações e sensibilidade.
- Episódio índice: primeira solicitação com decisão observável; para análise de aprovação inicial, registrar separadamente episódios cuja primeira solicitação é indeterminada e não reclassificá-la como primeira aprovação. Elegibilidade definida no instante da primeira recusa, sem informações futuras; considerar somente episódios iniciados com recusa para a coorte de recuperação do MVP.
- Cliente: unidade de randomização do piloto, para reduzir contaminação entre episódios. Para análise causal principal, usar primeiro episódio elegível por cliente como evento índice, definido antes da atribuição; acompanhar custos e resultados na mesma janela, por intenção de tratar.
- Moeda única BRL; valores em centavos; datas e janela documentadas; excluir coortes imaturas de indicadores de acompanhamento e reportar quantidade excluída.

### 5. Regras de atuação
| Código | Situação | Ação proposta | Restrição |
|---|---|---|---|
| R01 | Cartão não desbloqueado | Orientação ao fluxo oficial autenticado | Sem desbloqueio automático |
| R02 | Cartão vencido | Orientação de renovação | Sem solicitação de dados sensíveis |
| R03 | Falha técnica identificada | Encaminhar para produto/operações | Não recomendar novas tentativas indiscriminadas |
| R04 | Restrição financeira | Comunicação informativa, sem incentivo ao crédito | Fora do piloto comercial inicial |
| R05 | Suspeita de fraude/bloqueio de segurança | Encaminhar fluxo oficial de segurança | Exclusão absoluta das campanhas comerciais |
| R06 | Motivo indeterminado | Investigar, sem ação comercial automática | Não inferir causa |
| R07 | Contato não permitido, frequência excedida ou situação vulnerável sinalizada | Suprimir contato | Regras de governança prevalecem |

Piloto inicial: orientação para desbloqueio ou renovação, separada por motivo e após validação de elegibilidade. Preferências, base legal aplicável, finalidade e supressões devem ser avaliadas em implantação real; nenhuma mensagem real será enviada. Limite inicial simulado: uma comunicação por cliente em sete dias, sem duplicar contatos; interromper se houver recuperação confirmada ou impedimento de segurança, respeitando a finalidade. Esses limites são hipóteses de design, não regras de mercado.

### 6. Indicadores e critérios
| Indicador | Fórmula/definição |
|---|---|
| Aprovação por tentativa | Tentativas aprovadas / (aprovadas + recusadas), com indeterminadas reportadas à parte |
| Recusa por tentativa | Recusadas / (aprovadas + recusadas) |
| Aprovação inicial | Episódios com primeira tentativa aprovada / episódios cuja primeira tentativa teve decisão definida |
| Recuperação autorizada 24h/7d | Episódios inicialmente recusados, elegíveis no instante índice, com aprovação vinculada dentro da janela / episódios elegíveis com janela madura |
| Recuperação financeira 7d | Episódios elegíveis com nova aprovação vinculada em 7d e confirmação financeira até prazo fixo adicional documentado / episódios elegíveis com observação completa |
| Recorrência 30d | Clientes da coorte índice com compra confirmada distinta do episódio índice nos 30 dias subsequentes / clientes da coorte com janela madura |
| Efeito incremental | Diferença de proporções de recuperação financeira entre grupos atribuídos ao tratamento e controle, por intenção de tratar |
| Margem incremental por mil episódios índice | 1.000 × (média da contribuição líquida por episódio índice no tratamento − média no controle), cada cliente contribuindo com um episódio índice; contribuição inclui receitas atribuíveis menos custos variáveis, perdas atribuíveis e custo da intervenção, sem duplicidade |
| Proteção | Reclamações por mil clientes atribuídos, contatos por cliente, perdas em valor e por volume confirmado, violações de elegibilidade |

Os indicadores de autorização e confirmação não são intercambiáveis. Quantificar indeterminados, vínculos ambíguos, reversões e maturação. Sem experimento real, reportar apenas efeito simulado ou cenário, nunca eficácia comprovada.

### 7. Hipóteses e validação
H1: motivos e canais concentram fricções; avaliar Pareto por episódios e volume deduplicado. H2: uma recusa está associada a menor recorrência; comparar coortes e estratos de utilização anterior, não inferir causalidade. H3: intervenções de orientação melhoram recuperação financeira; piloto aleatorizado por cliente, estratificado por motivo e comportamento prévio, com teste de equilíbrio e intenção de tratar. H4: a margem incremental supera o custo; calcular contribuição por grupo, incerteza e cenários. H5: regras simples podem competir com modelo de propensão; avaliar somente depois do MVP, com corte temporal e baseline. Propensão à recuperação espontânea não equivale a efeito de tratamento.

### 8. Requisitos funcionais e aceitação
| ID | Prioridade | Requisito | Critério de aceitação verificável |
|---|---|---|---|
| RF01 | Essencial | Reconstruir episódios e deduplicar tentativas | Duplicatas de chave não inflam KPIs; casos de teste com tentativas repetidas e vínculos ambíguos; erro de vínculo reportado |
| RF02 | Essencial | Diagnosticar desempenho por motivo, canal e período | Totais conciliam com dados-base; indeterminados separados; filtros preservam denominadores |
| RF03 | Essencial | Medir recuperação e recorrência | Janelas 24h, 7d e 30d; sem eventos futuros na elegibilidade; coortes imaturas identificadas |
| RF04 | Essencial | Produzir recomendações rastreáveis | Cada ação contém regra, motivo, segmento, responsável, data e prioridade; bloqueios prevalecem; zero violações no teste |
| RF05 | Diferencial | Simular piloto e documentar experimento | Randomização reproduzível por cliente; sem sobreposição entre grupos; tamanho amostral e MDE definidos com premissas; análise por intenção de tratar; IC de 95% e proteção |
| RF06 | Essencial | Dimensionar impacto financeiro | Volume deduplicado e confirmado separado de receita; margem líquida de custos pertinentes; cenários e ponto de equilíbrio reproduzíveis |
| RF07 | Diferencial | Exibir interface de apoio à decisão | Gestor consegue localizar motivo prioritário, público elegível e recomendação; resultados conciliam com tabelas analíticas |
| RF08 | Opcional | Avaliar modelo de propensão | Baseline simples, validação temporal, calibração, prevenção de vazamento e benefício operacional; sem alegação causal |

Requisitos não funcionais: execução reproduzível por seed e versões; custo adicional zero; ausência de dados reais/credenciais; verificações de integridade e chaves; fórmulas documentadas; exportação pública independente de acesso pago; nenhuma ação real. Latência de produção e SLA não serão prometidos.

### 9. Priorização e caminho de execução
1. RF01 → RF02 → RF03: base confiável e diagnóstico.
2. RF04 → RF06: ações elegíveis e decisão financeira.
3. RF05: validação experimental simulada, com tamanho de amostra orientado por efeito mínimo relevante, risco e margem.
4. RF07: interface orientada à decisão.
5. RF08: somente se superar o baseline e houver ganho claro de carreira/negócio.
Não atribuir notas RICE com alcance ou esforço inventados. A ordem é proposta por dependência e relevância; revisão após perfil dos dados.

### 10. Critérios de aprovação da versão de portfólio
- Testes de integridade, deduplicação, maturação e reconcilição aprovados.
- Zero recomendações comerciais para casos bloqueados nos testes.
- Experimento e premissas explicitamente simulados, resultados negativos também reportados.
- Todas as recomendações vinculadas a evidência e regra de negócio.
- Demonstração pública e código reproduzíveis; nota de auditoria >=85/100, sem falha crítica.
- Requisitos, decisões, arquitetura, métricas, estratégias e limitações visíveis no repositório.

### 11. Referências e limites
Banco Central: https://www.bcb.gov.br/estabilidadefinanceira/instituicaopagamento ; https://www.bcb.gov.br/estabilidadefinanceira/arranjospagamento ; https://dadosabertos.bcb.gov.br/dataset/estatisticas-meios-pagamentos
ANPD: https://www.gov.br/anpd/pt-br/assuntos/noticias/anpd-lanca-guia-orientativo-sobre-legitimo-interesse
As fontes públicas sustentam o contexto, não as taxas, regras específicas de um banco ou parâmetros simulados. Taxas, custos, volume e parâmetros de experimento serão definidos e justificados na fase de dados. Pesquisa de mercado complementar e entrevistas reais não realizadas; tecnologia definitiva e disponibilidade semanal ainda pendentes.
