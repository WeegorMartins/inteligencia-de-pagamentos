# Guia de reprodução e verificação

Há dois caminhos: **avaliar o produto sem Databricks** ou **reconstruir a base e as etapas analíticas**. O primeiro não executa os notebooks; o segundo grava tabelas de projeto em ambiente próprio. Não execute ambos desnecessariamente.

## 1. Demonstração sem infraestrutura

1. Extraia o pacote mantendo as subpastas.
2. Na pasta `interface/`, abra `painel_pagamentos_v1.html` no navegador. Navegue pelas oito áreas e seletores. Não é necessário servidor ou conta. A cópia em `docs/index.html` é idêntica e destina-se à hospedagem estática no GitHub Pages a partir de `main:/docs`.
3. Na pasta `financeiro/`, abra `09A_modelo_economico_pagamentos.xlsx` em Excel ou LibreOffice. Altere somente células âmbar. Com B13 = R$ 100, a coorte de 519 deve apresentar −R$ 49,53 e −R$ 95,43/mil; a matriz (25% resposta, 0,2% perda) deve refletir o mesmo saldo/mil. Restaure B13 para zero ao finalizar.
4. Consulte o [parecer](parecer_financeiro.md). A recomendação operacional permanece bloqueada em todas as hipóteses.

Regerar painel e testar conteúdo (Python 3, Node.js moderno apenas para o teste):

```bash
cd interface
python 08B_gerar_interface.py ../resultados/08A_pacote_interface_executiva.csv
node 08B_teste_interface.js
```

A geração deve imprimir 325 registros, 30 seções, 45 reconciliações de conteúdo e SHA-256 lógico `91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb`. O teste Node checa 62 estados em DOM simulado, não substitui teste visual de navegador. A planilha é autônoma. Para regenerar sua evidência, a partir de `financeiro/`:

```bash
python 09A_extrair_evidencias.py ../resultados/08A_pacote_interface_executiva.csv evidencias_financeiras.json
```

O gerador XLSX de autoria utiliza runtime Node com `@oai/artifact-tool`; não é dependência para abrir a planilha. Consulte [README do modelo](../financeiro/README_09A.md). O extrator é fixado ao retrato original e rejeita outro hash; não substituir o pacote sem revalidação.

## 2. Ambiente Databricks

**Aviso de gravação:** os notebooks usam nomes de schemas e tabelas fixos, `CREATE OR REPLACE`, `DROP TABLE IF EXISTS` de marcadores e overwrite. Use um workspace pessoal e isolado, sem tabelas de terceiros; se já existir outra execução de portfólio, preserve exportação e versão antes de reprocessar. O padrão original usa o catálogo `workspace`. Se o catálogo gravável tiver outro nome, adapte consistentemente todas as referências qualificadas em uma cópia dos notebooks; não altere apenas o 00. Não execute em catálogo empresarial.

- Python, Spark SQL, PySpark e Delta no ambiente Databricks; para 07B/07C, NumPy, pandas, scikit-learn, joblib e threadpoolctl disponíveis no ambiente. O código registra versões no Controle e compara o ambiente na reprodução do artefato. Não instalar cegamente versões diferentes. O retrato agregado e o código não provam equivalência bit a bit entre versões de Spark ou bibliotecas.
- Importe os arquivos de `notebooks/` como fontes Databricks (marcadores `COMMAND ----------` separam células). Os notebooks .py dependem da sessão Spark e não devem ser executados simplesmente com Python local.
- Abra o 00 e confira o catálogo `workspace` já configurado nas fontes efetivamente exportadas. Se necessário, adapte todas as referências em uma cópia para o catálogo pessoal gravável escolhido. Execute célula por célula; confirme quatro schemas e a tabela de teste Delta com três registros e status APROVADO.
- Em cada notebook seguinte, execute as células em ordem, valide logs, inspecione manifestos e só então passe para o próximo. As sessões podem ser independentes; visões temporárias são locais ao notebook/sessão. Se reiniciar sessão ou falhar célula intermediária, não suponha que o estado de Python permaneceu.

## 3. Ordem de execução e critérios

| Ordem | Notebook | Saída/portão esperado | Tabelas Gold |
|---:|---|---|---:|
| 1 | 00_configuracao_ambiente.sql | catálogo e quatro schemas, três registros de teste | — |
| 2 | 01_geracao_dados.py | cadastro piloto, mil clientes e 1.200 cartões | — |
| 3 | 01B_geracao_transacoes.py | transações piloto, contratos e testes do gerador | — |
| 4 | 02_tratamento_qualidade.py | 69/69 verificações piloto; auditoria persistida | — |
| 5 | 03_reconstrucao_episodios.py | 12/12 estrutura de episódio piloto; avaliação da verdade isolada | — |
| 6 | 04A_teste_robustez_episodios.py | 10 cenários adversariais detectados; F1 40% | — |
| 7 | 04B_geracao_escala_5000.py | 39/39; 164.279 tentativas, 158.361 episódios verdadeiros, 1.969 retransmissões | — |
| 8 | 04C_tratamento_episodios_5000.py | 69 + 12; 158.361 episódios estimados; APROVADO_ESTRUTURAL | — |
| 9 | 05A_diagnostico_pagamentos.py | 34 verificações; manifesto diagnóstico | 5 |
| 10 | 05B_friccoes_pagamentos.py | 47; manifesto fricções, variante de escala fixa recomendada | 5 |
| 11 | 05C_segmentacao_clientes.py | 64; 5.000 clientes | 3 |
| 12 | 05D_coortes_recorrencia.py | 31; 4.996 clientes índice | 3 |
| 13 | 05E_priorizacao_oportunidades.py | 60; 7 regras | 3 |
| 14 | 06A_elegibilidade_crm.py | 48; 1.046 índices, 1.038 maduros | 3 |
| 15 | 06B_desenho_experimental.py | 35; 519 em cada grupo, sem tratamento real | 4 |
| 16 | 06C_simulacao_impacto_crm.py | 36; 6 cenários, 500 réplicas/configuração | 4 |
| 17 | 07A_base_modelo_recorrencia.py | 32; 33.832 observações, 13 variáveis | 3 |
| 18 | 07B_modelagem_recorrencia.py | 56; 15.968 previsões cliente-data de val/teste; árvores de gradiente | 5 |
| 19 | 07C_governanca_modelo_recorrencia.py | 49; preferir recência, bloqueado | 6 |
| 20 | 08A_pacote_interface_executiva.py | 52; pacote aprovado estruturalmente, 30 seções/325 registros | 1 |

Os notebooks 11A e 11B são auditorias adicionais, não etapas de geração. O 11A valida o retrato histórico fixado pelo hash e foi reportado aprovado 53/53; o 11B testou a alternativa numérica em visões temporárias, sem alterar tabelas ou manifestos, e foi reportado aprovado 34/34. Ambos estão vinculados ao retrato histórico; não os execute sobre uma reconstrução nova sem adaptar e revisar suas condições de referência. A fonte recomendada de 05B incorpora a fórmula ensaiada. A [fonte histórica](historico/05B_friccoes_pagamentos_original.py) preserva precisamente o código exportado que produziu o retrato. A cadeia completa com a variante recomendada ainda não foi executada.

As etapas de piloto 01–04A são evidências separadas, não alimentam as tabelas da escala principal; 04B e 04C são a cadeia da escala 5.000. Executar todas as etapas na ordem acima é o percurso previsto para reconstrução; a equivalência de resultado deve ser demonstrada por comparação. Não contar etapas reexecutadas como novos testes. Parâmetros, contratos, sementes e fontes históricas estão preservados nesta versão candidata.

## 4. Exportar e comparar

Na última tabela do 08A (célula 7), baixe todos os 325 registros como CSV sem reescrever em editor de planilha, que pode modificar JSON ou tipos. A célula 6 confirma o marcador de aprovação e hash. Compare com `resultados/08A_pacote_interface_executiva.csv`. Divergência de hash em nova execução **não demonstra automaticamente corrupção**, porque versões e aritmética distribuída podem mudar representações numéricas. Compare esquema, chaves, contagens, identidades exatas e métricas com tolerância absoluta de 10⁻¹² apenas para valores JSON de ponto flutuante, sem tolerância relativa; explique diferenças antes de aprovar novo retrato. Na raiz do pacote:

```bash
python testes/comparar_retratos.py resultados/08A_pacote_interface_executiva.csv /caminho/nova_exportacao.csv
```

O comparador verifica os hashes de cada CSV e suas chaves lógicas. O arquivo original não deve ser sobrescrito. Aprovação da comparação não constitui validação integral; se a nova execução tiver diferenças materiais, investigue e mantenha o retrato original. O extrator financeiro e a documentação permanecem ancorados no hash original; eventual atualização exige reconciliação, regeneração e nova revisão explícita.

`testes/verificar_pacote.py` verifica a integridade da versão entregue (código dos notebooks, catálogo de campos exportados, reconciliações da interface e teste Node se instalado), sem Spark. Para inspeção adicional [qualidade](qualidade_e_limites.md). A variante 05B foi ensaiada isoladamente, a causa histórica não está demonstrada e a reconstrução em ambiente limpo segue pendente; **não use esta entrega como certificação de reprodução fim a fim**.

## 5. Se ocorrer erro

- Não pular a etapa com falha. Leia a mensagem e confirme schema, sessão, dependências e manifesto, antes de tentar novamente.
- Se o manifesto anterior estiver ausente, localize o primeiro notebook que não completou sua materialização. Não recriar marcador manualmente nem desabilitar assert. Se um notebook padrão for reexecutado, os descendentes deixam de corresponder à execução anterior; reprocesse a partir dele em ordem, após preservar o retrato anterior.
- No caso conhecido 05B, os 47 testes passaram, mas igualdade exata pós-gravação falhou antes do manifesto. A reexecução original 05A–05C passou; uma alternativa de escala fixa foi aprovada em ensaio isolado 11B e está nas fontes recomendadas, não há teste ponta a ponta atualizado. Não alegar causa específica sem confronto de diferenças.
- Nunca substituir dados reais, misturar resultados de execuções diferentes ou exportar tabelas de grão individual para a demonstração pública.
