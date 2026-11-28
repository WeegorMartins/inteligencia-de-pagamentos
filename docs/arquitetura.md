# Arquitetura implementada

## Escopo e decisões

Ambiente educacional pessoal Databricks; catálogo gravável confirmado no ambiente original: `workspace`. SQL e PySpark para transformação e testes, Python para simulação, scikit-learn para comparação de referências e modelos, Delta Lake para persistência. A interface final é HTML autônomo e o modelo financeiro é XLSX, ambos a partir de agregados. Não há serviço remoto, API de pagamento, credencial, agendador, MLflow externo ou integração real.

| Camada | Esquema | Responsabilidade | Produção do projeto |
|---|---|---|---|
| Bronze | `pagamentos_bronze` | Receber linhas brutas de cadastro, transações e relacionamento sintéticos | 6 tabelas por escala |
| Silver | `pagamentos_silver` | Validar relações, deduplicar autorizações, vincular e agregar episódios | 8 tabelas por escala |
| Gold | `pagamentos_gold` | Indicadores, coortes, políticas, experimentação, modelos, agregados para interface | 45 tabelas escala principal |
| Controle | `pagamentos_controle` | Verdade de vínculos isolada, auditorias, manifestos, metadados de versão e decisão | Sem consumo comercial |

Sufixos `_piloto` e `_escala_5000` protegem os dois conjuntos. A expansão não é subconjunto do piloto: cinco lotes independentes de mil clientes, IDs prefixados por lote, sementes fixas (04B), estabelecimentos compartilhados. Período principal [2025-01-01, 2026-01-01), UTC. Centavos inteiros na persistência financeira; conversão para BRL na apresentação.

## Relações

```mermaid
erDiagram
    CLIENTES ||--o{ CARTOES : possui
    CLIENTES ||--o{ EVENTOS_RELACIONAMENTO : registra
    CARTOES ||--o{ ESTADOS_CARTAO : registra
    CARTOES ||--o{ AUTORIZACOES : recebe
    AUTORIZACOES ||--o{ EVENTOS_FINANCEIROS : gera
    EPISODIOS ||--|{ VINCULOS_EPISODIOS : agrupa
    AUTORIZACOES ||--|| VINCULOS_EPISODIOS : pertence
```

Diagrama lógico (não afirma que chaves estrangeiras são impostas pelo catálogo). Uma tentativa pode ter confirmação e ajustes; agregue financeiro por tentativa **antes** de juntar para evitar multiplicação. Granularidade e identificadores em [Dicionário](dicionario_dados.md).

## Linhagem e divisão de responsabilidades

```mermaid
flowchart TD
    Z["00 · ambiente"] --> A["01 + 01B · piloto"] --> B["02 · qualidade piloto"] --> C["03 · episódios piloto"] --> D["04A · cenários adversariais"]
    Z --> E["04B · escala 5000"] --> F["04C · Silver e episódios"]
    D -. evidência metodológica .-> F
    F --> G["05A → 05B → 05C → 05D → 05E"]
    G --> H["06A → 06B → 06C"]
    H --> I["07A → 07B → 07C"]
    I --> J["08A · pacote agregado"]
    J --> K["08B · painel"]
    J --> L["09A · modelo financeiro"]
```

Os notebooks Gold verificam o manifesto aprovado da etapa anterior e as respectivas relações entre IDs de execução. Em geral, invalidam o marcador da própria etapa **antes** de materializar tabelas; reconciliações e auditoria antecedem o novo marcador. Escritas entre tabelas Delta e marcadores não são transações atômicas coordenadas. Uma falha pode deixar tabelas parciais no catálogo; nunca considerar existência de tabela evidência de aprovação. Execuções posteriores podem sobrescrever auditorias da escala: não se trata de trilha imutável ou orquestração de produção.

A regra de associação em 04C particiona por cartão, estabelecimento, valor, moeda e canal, ordenada por tempo e identificador; abre novo episódio após aprovação, indeterminação, motivo anterior fora do conjunto repetível, empate ou intervalo superior a 48h. A verdade sintética é lida somente após a materialização para avaliar pares em 2/24/48h. Não é utilizada como variável de modelo ou de elegibilidade.

## Controles e exportação

08A consulta uma lista fechada de agregados, sem colunas de cliente/cartão/tentativa/estabelecimento, previsões individuais ou binário de modelo. Uma linha por seção/chave lógica, JSON serializado de maneira canônica, SHA-256 individual e hash lógico global no retrato. O pacote contém 325 registros/30 seções; a lista de campos autorizados está no próprio 08A. HTML e planilha consomem esse retrato, não consultam tabelas Databricks no navegador. Hash não substitui assinatura, anonimização ou autorização.

**Registro de estabilidade:** cálculo ponderado em ponto flutuante de 05B apresentou falha de igualdade pós-gravação em sessão anterior e voltou a funcionar após reexecução. A origem exata não está comprovada. A alternativa em escala fixa foi aprovada em ensaio isolado 11B (34/34 reportadas); fonte original preservada, variante recomendada nas fontes. A cadeia completa corrigida ainda não foi reexecutada. Ver [Reprodução](reproducao.md).
