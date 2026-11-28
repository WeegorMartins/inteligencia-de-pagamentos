# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'
C='workspace.pagamentos_controle'
A=f'{S}.autorizacoes_piloto'
F=f'{S}.eventos_financeiros_piloto'
K=f'{S}.cartoes_piloto'
V=f'{C}.verdade_vinculos_piloto'
M=f'{S}.vinculos_episodios_piloto'
E=f'{S}.episodios_piloto'
CORTE='2026-01-01 00:00:00'  # exclusivo, UTC
JANELA=48 # horas entre tentativas consecutivas; não é limite da duração total
MOTIVOS="'FALHA_OPERACIONAL','FALHA_AUTENTICACAO','LIMITE_INSUFICIENTE','CARTAO_NAO_DESBLOQUEADO'"
def escalar(q): return spark.sql(q).first()[0]
assert escalar(f'SELECT COUNT(*) FROM {A}')==33540
assert escalar(f'SELECT COUNT(DISTINCT tentativa_id) FROM {A}')==33540
assert escalar(f'SELECT COUNT(*) FROM {F}')==28672
print('Origem Silver piloto confirmada.')

# COMMAND ----------

def consulta_vinculos(horas):
    assert horas in (2,24,48)
    return f'''WITH anteriores AS (
      SELECT a.*,
        LAG(evento_em) OVER w AS anterior_em,
        LAG(decisao) OVER w AS anterior_decisao,
        LAG(motivo_recusa) OVER w AS anterior_motivo
      FROM {A} a
      WINDOW w AS (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal
                   ORDER BY evento_em,tentativa_id)
    ), limites AS (
      SELECT *, CASE WHEN anterior_em IS NULL OR anterior_decisao <> 'RECUSADA'
        OR anterior_motivo IS NULL OR anterior_motivo NOT IN ({MOTIVOS})
        OR unix_timestamp(evento_em)-unix_timestamp(anterior_em) <= 0
        OR unix_timestamp(evento_em)-unix_timestamp(anterior_em) > {horas*3600}
        THEN 1 ELSE 0 END AS novo
      FROM anteriores
    ), grupos AS (
      SELECT *, SUM(novo) OVER (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal
        ORDER BY evento_em,tentativa_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS grupo
      FROM limites
    )
    SELECT tentativa_id,cartao_id,estabelecimento_id,valor_centavos,moeda,canal,evento_em,decisao,motivo_recusa,
      FIRST_VALUE(tentativa_id) OVER (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal,grupo
        ORDER BY evento_em,tentativa_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS episodio_id,
      ROW_NUMBER() OVER (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal,grupo
        ORDER BY evento_em,tentativa_id) AS ordem_tentativa
    FROM grupos'''
qmap=consulta_vinculos(JANELA)
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ep_mapa AS {qmap}')
print('Mapa estimado criado sem consultar a verdade sintética.')

# COMMAND ----------

qep=f'''WITH financeiro AS (
 SELECT tentativa_id,
   MIN(CASE WHEN tipo='CONFIRMACAO' THEN evento_em END) AS confirmacao_em,
   SUM(valor_centavos) AS volume_liquido_centavos,
   SUM(receita_centavos) AS receita_centavos,
   SUM(custo_centavos) AS custo_centavos,
   SUM(perda_centavos) AS perda_centavos
 FROM {F} GROUP BY tentativa_id
), agregado AS (
 SELECT m.episodio_id,m.cartao_id,k.cliente_id,m.estabelecimento_id,m.valor_centavos,m.moeda,m.canal,
   MIN(m.evento_em) AS inicio_em,MAX(m.evento_em) AS fim_em,COUNT(*) AS qtd_tentativas,
   MAX(CASE WHEN m.ordem_tentativa=1 THEN m.decisao END) AS decisao_inicial,
   MAX(CASE WHEN m.ordem_tentativa=1 THEN m.motivo_recusa END) AS motivo_inicial,
   MIN(CASE WHEN m.decisao='APROVADA' THEN m.evento_em END) AS aprovacao_em,
   SUM(CASE WHEN m.decisao='APROVADA' THEN 1 ELSE 0 END) AS qtd_aprovacoes,
   MIN(f.confirmacao_em) AS confirmacao_em,
   SUM(COALESCE(f.volume_liquido_centavos,0)) AS volume_liquido_centavos,
   SUM(COALESCE(f.receita_centavos,0)) AS receita_centavos,
   SUM(COALESCE(f.custo_centavos,0)) AS custo_centavos,
   SUM(COALESCE(f.perda_centavos,0)) AS perda_centavos
 FROM pg_ep_mapa m JOIN {K} k ON m.cartao_id=k.cartao_id
 LEFT JOIN financeiro f ON m.tentativa_id=f.tentativa_id
 GROUP BY m.episodio_id,m.cartao_id,k.cliente_id,m.estabelecimento_id,m.valor_centavos,m.moeda,m.canal
), flags AS (
 SELECT *, CASE WHEN decisao_inicial='RECUSADA' AND motivo_inicial IN ({MOTIVOS}) THEN 1 ELSE 0 END AS motivo_investigavel,
 CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(inicio_em)>86400 THEN 1 ELSE 0 END AS janela_24h_completa,
 CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(inicio_em)>604800 THEN 1 ELSE 0 END AS janela_7d_completa,
 CASE WHEN decisao_inicial='RECUSADA' AND aprovacao_em IS NOT NULL
 AND unix_timestamp(aprovacao_em)-unix_timestamp(inicio_em) BETWEEN 1 AND 86400 THEN 1 ELSE 0 END AS recuperou_24h,
 CASE WHEN decisao_inicial='RECUSADA' AND aprovacao_em IS NOT NULL
 AND unix_timestamp(aprovacao_em)-unix_timestamp(inicio_em) BETWEEN 1 AND 604800 THEN 1 ELSE 0 END AS recuperou_7d,
 CASE WHEN decisao_inicial='RECUSADA' AND confirmacao_em IS NOT NULL
 AND unix_timestamp(confirmacao_em)-unix_timestamp(inicio_em) BETWEEN 1 AND 604800 THEN 1 ELSE 0 END AS confirmou_7d
 FROM agregado
)
SELECT *, receita_centavos-custo_centavos-perda_centavos AS contribuicao_centavos FROM flags'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ep_resumo AS {qep}')
print('Episódios estimados e eventos financeiros agregados.')

# COMMAND ----------

checks=[('mapa_total','SELECT COUNT(*) FROM pg_ep_mapa',33540),
 ('mapa_chave','SELECT COUNT(*)-COUNT(DISTINCT tentativa_id) FROM pg_ep_mapa',0),
 ('episodio_chave','SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM pg_ep_resumo',0),
 ('tentativas_reconciliadas','SELECT SUM(qtd_tentativas) FROM pg_ep_resumo',33540),
 ('aprovacoes_reconciliadas','SELECT SUM(qtd_aprovacoes) FROM pg_ep_resumo',28716),
 ('multiplas_aprovacoes','SELECT COUNT(*) FROM pg_ep_resumo WHERE qtd_aprovacoes>1',0),
 ('ordem_invalida','SELECT COUNT(*) FROM pg_ep_resumo WHERE inicio_em>fim_em OR (aprovacao_em IS NOT NULL AND aprovacao_em<inicio_em)',0),
 ('recuperacao_inconsistente','SELECT COUNT(*) FROM pg_ep_resumo WHERE recuperou_24h>recuperou_7d OR confirmou_7d>recuperou_7d',0)]
for campo in ['volume_liquido_centavos','receita_centavos','custo_centavos','perda_centavos']:
    origem='valor_centavos' if campo=='volume_liquido_centavos' else campo
    checks.append((f'reconcilia_{campo}',f'SELECT SUM({campo}) FROM pg_ep_resumo',escalar(f'SELECT SUM({origem}) FROM {F}')))
resultado=[]
for nome,q,esperado in checks:
    obtido=int(escalar(q)); resultado.append((nome,obtido,int(esperado),'APROVADO' if obtido==esperado else 'REPROVADO'))
display(spark.createDataFrame(resultado,'teste STRING, observado LONG, esperado LONG, status STRING'))
assert all(r[-1]=='APROVADO' for r in resultado),'Falha estrutural: não avance.'
print(f'TESTES DE EPISODIOS: {len(resultado)}/{len(resultado)} APROVADOS')

# COMMAND ----------

spark.sql(f'CREATE OR REPLACE TABLE {M} USING DELTA AS SELECT * FROM pg_ep_mapa')
spark.sql(f'CREATE OR REPLACE TABLE {E} USING DELTA AS SELECT * FROM pg_ep_resumo')
for tabela,visao in [(M,'pg_ep_mapa'),(E,'pg_ep_resumo')]:
    for x,y in [(tabela,visao),(visao,tabela)]:
        assert escalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0
    print(tabela,escalar(f'SELECT COUNT(*) FROM {tabela}'),'registros — conteúdo reconciliado')

# COMMAND ----------

# Pares não ordenados de tentativas: TP = pares juntos em ambas as partições.
# Evita materializar todos os pares possíveis: usa n*(n-1)/2 por grupo e interseção.
assert escalar(f'SELECT COUNT(*) FROM {V}')==33540
assert escalar(f'SELECT COUNT(DISTINCT tentativa_id) FROM {V}')==33540
assert escalar(f'SELECT COUNT(*) FROM {M} m LEFT JOIN {V} v ON m.tentativa_id=v.tentativa_id WHERE v.tentativa_id IS NULL OR v.episodio_verdade_id IS NULL')==0

def consulta_avaliacao(mapa):
    return f'''WITH cruz AS (
      SELECT m.episodio_id,v.episodio_verdade_id,COUNT(*) n
      FROM {mapa} m JOIN {V} v ON m.tentativa_id=v.tentativa_id
      GROUP BY m.episodio_id,v.episodio_verdade_id
    ), estimado AS (SELECT episodio_id,SUM(n) n FROM cruz GROUP BY episodio_id),
    real AS (SELECT episodio_verdade_id,SUM(n) n FROM cruz GROUP BY episodio_verdade_id),
    tp AS (SELECT COALESCE(SUM(n*(n-1)/2),0) n FROM cruz),
    pe AS (SELECT COALESCE(SUM(n*(n-1)/2),0) n,COUNT(*) episodios FROM estimado),
    pr AS (SELECT COALESCE(SUM(n*(n-1)/2),0) n,COUNT(*) episodios FROM real),
    exatos AS (SELECT COUNT(*) n FROM cruz c JOIN estimado e ON c.episodio_id=e.episodio_id
      JOIN real r ON c.episodio_verdade_id=r.episodio_verdade_id WHERE c.n=e.n AND c.n=r.n)
    SELECT tp.n AS tp,pe.n-tp.n AS fp,pr.n-tp.n AS fn,pe.episodios AS episodios_estimados,
      pr.episodios AS episodios_verdadeiros,exatos.n AS episodios_exatos FROM tp CROSS JOIN pe CROSS JOIN pr CROSS JOIN exatos'''
metricas=[]
for h in (2,24,48):
    if h==JANELA: mapa=M
    else:
        mapa=f'pg_ep_sens_{h}'
        spark.sql(f'CREATE OR REPLACE TEMP VIEW {mapa} AS {consulta_vinculos(h)}')
    tp,fp,fn,ne,nv,exatos=map(int,spark.sql(consulta_avaliacao(mapa)).first())
    p=tp/(tp+fp) if tp+fp else 0.0
    r=tp/(tp+fn) if tp+fn else 0.0
    f1=2*p*r/(p+r) if p+r else 0.0
    metricas.append((h,tp,fp,fn,ne,nv,exatos,p,r,f1))
display(spark.createDataFrame(metricas,'janela_h LONG,tp LONG,fp LONG,fn LONG,episodios_estimados LONG,episodios_verdadeiros LONG,episodios_exatos LONG,precisao DOUBLE,recall DOUBLE,f1 DOUBLE'))
print('Regra principal: 48h, definida antes da avaliação. Sensibilidade não é validação externa.')

# COMMAND ----------

# Todos os episódios inicialmente recusados; denominadores específicos para cada horizonte.
# Motivo investigável NÃO significa elegibilidade para CRM: estado, preferências e segurança serão avaliados depois.
qindic=f'''SELECT motivo_inicial,motivo_investigavel,COUNT(*) AS episodios_recusados,
 SUM(janela_24h_completa) AS base_24h,
 SUM(CASE WHEN janela_24h_completa=1 THEN recuperou_24h ELSE 0 END) AS recuperados_24h,
 SUM(janela_7d_completa) AS base_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) AS recuperados_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) AS confirmados_7d,
 SUM(CASE WHEN janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) AS volume_sem_aprovacao_7d_centavos
 FROM {E} WHERE decisao_inicial='RECUSADA' GROUP BY motivo_inicial,motivo_investigavel ORDER BY episodios_recusados DESC'''
display(spark.sql(qindic))
display(spark.sql(f'''SELECT decisao_inicial,COUNT(*) AS episodios,SUM(qtd_tentativas) AS tentativas,
 SUM(valor_centavos) AS volume_episodios_centavos FROM {E} GROUP BY decisao_inicial ORDER BY episodios DESC'''))
print('Resultados retrospectivos sintéticos. Não representam receita perdida nem eficácia de campanha.')

# COMMAND ----------

print("TESTES ESTRUTURAIS")
print(f"Aprovados: {sum(r[-1] == 'APROVADO' for r in resultado)}/{len(resultado)}")

print("\nDESEMPENHO DO ALGORITMO")
for h, tp, fp, fn, ne, nv, exatos, p, r, f1 in metricas:
    print(f"{h}h | Precisão: {p:.2%} | Recall: {r:.2%} | F1: {f1:.2%}")

print("\nINDICADORES DE RECUPERAÇÃO")
display(spark.sql("""
SELECT
    COUNT(*) AS episodios_recusados,
    SUM(janela_7d_completa) AS base_7d,
    SUM(CASE WHEN janela_7d_completa = 1
        THEN recuperou_7d ELSE 0 END) AS recuperados_7d,
    SUM(CASE WHEN janela_7d_completa = 1
        THEN confirmou_7d ELSE 0 END) AS confirmados_7d
FROM workspace.pagamentos_silver.episodios_piloto
WHERE decisao_inicial = 'RECUSADA'
"""))