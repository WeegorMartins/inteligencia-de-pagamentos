# Inteligência de Pagamentos e Recuperação de Receita

**Produto analítico para diagnóstico de pagamentos, priorização de fricções e avaliação econômica de intervenções.**

Weegor Martins Lucio · Projeto independente · Dados integralmente sintéticos · Jan–dez/2025 (UTC)

[**Abrir demonstração interativa**](https://weegormartins.github.io/inteligencia-de-pagamentos/) · [Resumo executivo (PDF)](docs/case_executivo.pdf) · [Documentação técnica](docs/arquitetura.md)

## A decisão de negócio

Uma autorização recusada é uma oportunidade comercial? Não necessariamente. Pode haver falha de jornada, restrição financeira, impedimento de segurança ou recuperação espontânea. Usar o valor solicitado como receita perdida ou abordar indiscriminadamente o cliente distorce a decisão.

Construí uma solução na perspectiva de um emissor fictício de cartões. Ela reconstrói episódios de compra a partir das tentativas observáveis, mede recuperação e recorrência, separa frentes de investigação, aplica uma política hipotética de elegibilidade e avalia a viabilidade de um piloto antes de qualquer intervenção.

**Decisão do estudo:** investigar a jornada de desbloqueio e de autenticação, manter controles de risco, não liberar piloto CRM sem validação real e preferir recência como referência analítica enquanto o benefício prático do modelo preditivo não for demonstrado.

## Resultados em destaque

| Evidência | Resultado |
|---|---:|
| Clientes sintéticos | 5.000 |
| Autorizações brutas → tentativas deduplicadas | 166.248 → 164.279 |
| Episódios reconstruídos | 158.361 |
| Aprovação por tentativa com decisão definida | 86,26% |
| Recuperação espontânea em 7 dias (recusas maduras) | 15,96% |
| Confirmação em 7 dias (mesma população) | 15,58% |
| Valor solicitado sem aprovação em 7 dias (janela madura) | R$ 3.031.049,00 |
| Volume investigável, não receita recuperável | R$ 2.177.757,00 |
| Contribuição líquida observada na base sintética | R$ 165.716,11 |

A análise CRM selecionou 1.046 índices de clientes segundo a política hipotética, com 1.038 maduros em 30 dias, separados em 519/519 para demonstração experimental retrospectiva. No cenário artificial de resposta condicional de 25%, a contribuição incremental **esperada** foi R$ 97,25 por mil índices, abaixo da meta gerencial de R$ 250. Sob estresse de perdas, passou a −R$ 255,22. Nenhum cenário original satisfez o critério financeiro simulado.

No teste temporal congelado, árvores de gradiente alcançaram AP de 0,2372 e ROC AUC de 0,7436, contra 0,1907 e 0,6849 da recência. Na capacidade mensal de 10%, porém, foram 193 positivos contra 191 (intervalo de confiança da diferença de precisão: −1,84 a +2,44 p.p.). Por isso, o modelo permanece um protótipo, não uma solução operacional.

## Explore o projeto

| O que avaliar | Onde encontrar |
|---|---|
| Interface de decisão: oito áreas, filtros e gráficos | [Demonstração web](https://weegormartins.github.io/inteligencia-de-pagamentos/) · [HTML para uso local](interface/painel_pagamentos_v1.html) |
| Modelo econômico editável, 63 combinações de sensibilidade | [Planilha financeira](financeiro/09A_modelo_economico_pagamentos.xlsx) |
| Síntese executiva e recomendações | [Estudo de caso](docs/estudo_de_caso.md) |
| Requisitos do produto e critérios de aceite | [Requisitos](docs/requisitos_produto.md) |
| SQL, PySpark, Delta Lake e rastreabilidade | [Arquitetura](docs/arquitetura.md) · [Notebooks](notebooks/) |
| Métricas, granularidade e contrato de exportação | [Dicionário](docs/dicionario_dados.md) · [Contrato de campos](docs/contrato_exportacao.csv) |
| Estratégia CRM e experimentação | [Estratégia](docs/estrategia_crm.md) |
| Viabilidade financeira | [Parecer](docs/parecer_financeiro.md) |
| Inteligência preditiva e governança | [Ficha técnica](docs/historico/ficha_modelo_recorrencia_v1.md) |
| Reexecução, verificações e limitações | [Guia de reprodução](docs/reproducao.md) · [Controle de qualidade](docs/qualidade_e_limites.md) |
| Próximas evoluções | [Plano de evolução](docs/evolucao.md) |

## Arquitetura

```mermaid
flowchart LR
    B["Bronze · dados sintéticos"] --> S["Silver · qualidade e episódios"]
    S --> G["Gold · diagnóstico, CRM, modelos"]
    G --> P["Pacote agregado 08A"]
    P --> I["Interface executiva HTML"]
    P --> F["Modelo econômico XLSX"]
    C["Controle · auditorias e manifestos"] -. valida .-> S
    C -. valida .-> G
    V["Verdade sintética · somente avaliação"] -. valida vínculo estimado .-> C
```

Databricks, SQL, Python/PySpark, Delta Lake, scikit-learn e interface HTML/CSS/JavaScript sem dependência de serviços externos. Foram reportadas **745 verificações automatizadas rastreadas** (incluem testes repetidos em escalas diferentes), 45 tabelas Gold e dez cenários adversariais separados. O pacote exportado contém 30 seções, 325 registros exclusivamente agregados e verificação de integridade SHA-256.

## Limites

Não são dados de instituição financeira real; os resultados dependem do simulador. Volume investigável não é receita, elegibilidade, resultado causal ou previsibilidade de recuperação. Nenhuma mensagem, decisão de crédito, alteração de limite, liberação de segurança ou campanha foi realizada. Não se trata de motor de autorização nem sistema em produção.

**Estado desta versão:** versão de portfólio 1.2, revisada para publicação. As auditorias adicionais 11A e 11B foram reportadas aprovadas no ambiente do autor, respectivamente 53/53 (somente leitura) e 34/34 (ensaio isolado). O retrato original permanece inalterado; a versão recomendada do 05B incorpora a alternativa numérica ensaiada, e a fonte histórica está arquivada. Não houve reprodução integral da cadeia corrigida em ambiente limpo. As oito áreas passaram por testes estruturais locais e o autor reportou aceite visual em 28/11/2026. Não houve inspeção independente de layout em navegador real. A interface é autônoma, sem integração em tempo real com o Databricks. Consulte a [auditoria](docs/auditoria_pre_publicacao.md).
