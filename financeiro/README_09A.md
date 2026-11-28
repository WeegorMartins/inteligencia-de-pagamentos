# Modelo econômico — fontes de reprodução
A planilha 09A é o artefato utilizável no Excel/LibreOffice, sem macros, conexões externas ou credenciais. As premissas em âmbar alimentam a matriz de sensibilidade. O parecer 09B explica metodologia e limites.

**Origem:** exportação agregada 08A do Databricks, já incluída no ZIP da interface 08B. O extrator Python aceita esse retrato aprovado; verifica os hashes de registros e do pacote, contagens e quantidade de registros por seção. O JSON agregado necessário também acompanha este ZIP.

1. Se desejar reconstruir o JSON: `python 09A_extrair_evidencias.py "08A_pacote_interface_executiva (1).csv" evidencias_financeiras.json`.
2. O gerador JS usa o ambiente de autoria com `@oai/artifact-tool` (runtime Codex); essa dependência é usada apenas na geração e nos testes, não para abrir a planilha. No ambiente que a fornece, rode `node 09A_gerar_modelo_financeiro.mjs /caminho/absoluto/deste/diretorio`. Ele cria XLSX, renders e verificações. Para reprodução fora desse ambiente, o workbook já contém todas as fórmulas nativas e fontes da análise, de modo que não é necessário instalar a biblioteca.
3. Na planilha, o cenário de entrada é restaurado depois dos testes: 519 índices, 25% de resposta, perda 0,2%, custo por índice R$0,20, custo fixo zero e meta R$0,25/índice.
4. Todos os resultados representam ensaios sintéticos; nenhuma recomendação operacional, receita recuperada ou efeito causal.

Verifique sempre a proveniência do CSV. O SHA-256 é verificação de conteúdo, não assinatura ou autorização.
