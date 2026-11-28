# Qualidade, evidências e pendências

## Registro de entregas

| Etapa | Verificações automatizadas rastreadas | Evidência |
|---|---:|---|
| 02 e 03 (piloto) | 69 + 12 = 81 | logs e capturas informadas |
| 04B (geração ampliada) | 39 | marcador geração |
| 04C (Silver e episódios ampliados) | 69 + 12 = 81 | marcador estrutural |
| 05A–05E (diagnóstico e cliente) | 34 + 47 + 64 + 31 + 60 = 236 | manifestos e logs |
| 06A–06C (CRM e experimento) | 48 + 35 + 36 = 119 | manifestos e logs |
| 07A–07C (modelo e governança) | 32 + 56 + 49 = 137 | manifestos e logs |
| 08A (pacote) | 52 | marcador e hash de pacote |
| **Total** | **745** | testes rastreados, com repetições de regras em escalas |

Escala principal: 45 tabelas Gold, seis tabelas Bronze e oito Silver; Controle separado. O 04A registra dez cenários adversariais à parte. A contagem não inclui todos os asserts, testes locais, checagens de ambiente, 45 reconciliações de conteúdo repetidas no 08B nem seus 62 estados DOM simulados. Não são 745 regras únicas ou resultado de auditoria externa.

### Proveniência

A execução Databricks foi reportada pelo autor por logs e capturas, sem acesso direto de verificação independente ao workspace; algumas evidências de contagem foram confirmadas pelo notebook sucessor. O retrato CSV realmente exportado contém 325 JSONs com hashes individuais, e hash lógico `91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb`. As conclusões quantitativas do README estão ancoradas no retrato. A verificação local do pacote não certifica autenticidade externa nem substitui manifestos.

Dois recortes desktop do painel foram visualmente conferidos no ambiente do autor; 62 estados foram exercitados com DOM simulado. Todas as abas financeiras foram renderizadas para QA na autoria. Recálculo em LibreOffice isolado sem erros; o autor confirmou no próprio ambiente as abas Impacto financeiro e Sensibilidade após custo fixo R$ 100 (−R$ 49,53/coorte e −R$ 95,43/mil; equilíbrio 33,03%; meta 54,05%). O autor reportou aceite visual final em 28/11/2026; não houve inspeção independente em navegador real de todas as páginas, de teclado ou de tela estreita.

## Limites materiais

| Tema | O que impede conclusão mais forte | Tratamento/ação |
|---|---|---|
| Geração | Taxas, eventos, relações e perdas artificiais; ausência de validade externa | Rotular dados sintéticos em todos os artefatos |
| Vínculo | 48h perfeito contra verdade em geração principal, F1 40% em cenários adversariais | Testar casos de colisão, mudança de canal/valor/cartão, múltiplas intenções |
| Recorrência | Associação condicionada a perfil anterior, maturação e composição; sem causalidade | Estratificar e usar experimento real apenas quando viável |
| CRM | Preferência simulada, sem base legal, entrega ou autorização; ausência de dados de contato | Bloqueio sempre ativo e validação prospectiva |
| Financeiro | Premissas artificiais, perda integral rara/asimétrica, custo fixo desconhecido | Modelo paramétrico explicitamente limitado a coorte |
| Modelo | 13 variáveis históricas, ausência de nova compra ≠ churn, mudança de prevalência/calibração | Preferir recência; sem crédito ou intervenção automática |
| Comparação | Amostras por cliente-data com clientes repetidos; bootstrap agrupado não prova estabilidade futura | Testar outras janelas e dados representativos |
| Persistência | Falhas parciais; auditoria sobrescrevível; 05B histórico: igualdade exata com float | Escala fixa ensaiada no 11B; reconstrução integral pendente; não manipular marcadores |
| Interface | Dados estáticos e teste visual parcial | Aceite visual reportado pelo autor; inspeção independente não realizada |
| Repositório | Fontes exportadas comparadas, sem inspeção do estado remoto nem reprodução limpa ponta a ponta | Aceite visual reportado; autorização de publicação pendente |

## Fase 11 — lista de verificação

- Reprodução técnica em ambiente isolado; revisar ordem, hashes, critérios, falha 05B e diferenças numéricas justificadas.
- Reconciliações financeiras, denominadores, simulações e incerteza; testar negativos e limites de elegibilidade.
- Revisar as oito páginas e alterações de filtros, teclado, layout estreito e acessibilidade; conferir texto da conclusão e não extrapolar.
- Fazer varredura de segredos/dados individuais, licenciamento e dependências; revisar arquivos públicos e privacidade.
- Avaliar requisitos, comunicação executiva, competências demonstráveis e aderência a vagas; aplicar rubrica original (meta >=85/100, sem falhas críticas).

## Evidências da revisão 11A/11B (27–28/11/2026)

- 11A: aprovação estrutural reportada pelo autor, 53/53 grupos, somente leitura; contagem histórica de 745 permanece.
- 21 fontes no ZIP Databricks, 19 Python sem alteração de lógica, notebook 00 com catálogo configurado e 03 com célula adicional exclusivamente de exibição. Os separadores, metadados de ambiente e código técnico exportados foram preservados.
- 05B: ensaio local confirma sensibilidade à ordem de adição de DOUBLE e estabilidade aritmética de escala fixa sobre dados mensais exportados. O notebook 11B verifica a mesma fórmula em Spark, sem alterar o estado aprovado. Resultado Spark reportado pelo autor: APROVADO_ISOLADO, 34/34, zero pendências. O 05B recomendado contém a fórmula ensaiada; o original foi preservado em histórico. Nenhuma tabela ou manifesto de negócio foi alterado. A causa histórica e a equivalência da cadeia completa corrigida não estão demonstradas.
- Revisão de padrões de segredo/host/e-mail nos códigos sem detecção; não certifica ausência absoluta de segredos. Não incluir ZIP bruto/manifest.mf no repositório.

- Interface 1.2: contraste de nove pares selecionados aprimorado; tabelas com região nomeada e acesso via teclado; 62 estados DOM simulados, 160 ocorrências de seletores, 318 tabelas e 102 SVG verificados estruturalmente. Sem certificação de acessibilidade nem verificação de layout em navegador real. O autor reportou aceite visual em 28/11/2026; não há certificação nem evidência individual de todos os estados.
- [Relatório de auditoria](auditoria_pre_publicacao.md) e comparador local de exportações incluídos.
