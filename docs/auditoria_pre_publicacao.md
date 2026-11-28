# Auditoria pré-publicação

Versão revisada 1.2 · 28/11/2026 · projeto independente, dados sintéticos.

| Evidência | Resultado | Escopo |
|---|---|---|
| Execuções Databricks históricas | 745 verificações rastreadas; 45 tabelas Gold | Incluem repetição de regras entre escalas. Resultados reportados pelo autor. |
| 11A — auditoria somente leitura | 53/53, APROVADO_ESTRUTURAL | Reportado pelo autor; retrato e manifestos existentes. |
| 11B — estabilidade de fricções | 34/34, APROVADO_ISOLADO | Reportado pelo autor; três reparticionamentos solicitados, reconciliação, caso sem suporte, comparações exatas e preservação de marcadores. |
| Fontes | 21 arquivos exportados, mais o 11B | Revisão semântica: 19 Python inalterados, catálogo configurado no 00, célula agregada de exibição no 03. |
| Retrato exportado | 30 seções, 325 registros, 351 pares seção-campo | Agregados sintéticos, hashes por registro e pacote. |
| Interface | 45 reconciliações, 62 estados simulados | Regeneração local, estrutura de gráficos, seletores e tabelas; contraste de pares selecionados. |
| Financeiro | Evidências recalculadas a partir do retrato | Cenários ilustrativos; planilha editável e revisada em autoria e no ambiente do autor. |

As 53 e 34 verificações adicionais não representam 87 testes históricos únicos, nem devem ser somadas ao total de 745. Os dez cenários adversariais do vínculo são evidência separada.

## Fonte histórica e variante recomendada

A falha de 05B ocorreu na comparação exata pós-gravação, após aprovação das 47 verificações. Uma reexecução histórica passou. A dependência da ordem da soma distribuída em DOUBLE é uma hipótese plausível, não uma causa demonstrada do incidente.

O 11B ensaiou a quantização da taxa mensal em inteiros de escala 10¹², ponderação em BIGINT com guarda de domínio e conversão final para DOUBLE. A alteração limita a aproximação de cada taxa válida a aproximadamente 0,5 × 10⁻¹² antes da conversão final, sem mudar contagens, população ou tratamento da ausência de suporte. A fórmula recomendada está em [05B](../notebooks/05B_friccoes_pagamentos.py); a [fonte original](historico/05B_friccoes_pagamentos_original.py) está arquivada. A guarda limita o volume permitido; não ampliar a escala sem revisão.

O retrato histórico permanece inalterado, com SHA-256 lógico:

`91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb`

Não houve reexecução integral com a variante recomendada. O comparador local é somente leitura e verifica duas exportações pelo contrato desta versão; diferenças numéricas toleradas não tornam uma nova execução automaticamente aprovada.

## Portão de publicação

- Verificações estruturais realizadas: aprovadas; nenhuma falha crítica identificada nas verificações concluídas.
- Visual: duas páginas desktop conferidas anteriormente pelo autor. A versão 1.2 preserva identidade visual e dados, com ajustes de foco, contraste e nomes acessíveis; em 28/11/2026 o autor comunicou aceite visual. Não foi fornecida evidência adicional de cada estado em navegador real, e a inspeção automatizada local não certifica acessibilidade.
- Reprodução integral em ambiente limpo: não realizada. A publicação como estudo independente deve preservar esta limitação.
- Privacidade: somente agregados sintéticos; sem contatos individuais, exportações brutas do workspace, credenciais ou modelo binário. A busca de padrões de segredo não é certificação.
- Direitos de uso: nenhuma licença de redistribuição foi adicionada sem decisão do autor. Dependências mantêm seus próprios termos.
- Publicação externa: depende de autorização explícita do autor; aceite visual não equivale a autorização de publicação. Nenhuma aprovação técnica é autorização de campanha, crédito ou operação.

Consulte [qualidade e limites](qualidade_e_limites.md) e [reprodução](reproducao.md).
