# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'; G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
E=f'{S}.episodios_{U}'; L=f'{S}.clientes_{U}'; P=f'{G}.perfil_clientes_{U}'
INICIO='2025-02-01 00:00:00'; CORTE='2026-01-01 00:00:00'; JANELA=30*86400
RUN=str(uuid4()); M=f'{C}.manifesto_coortes_{U}'
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1, f'Manifesto {n} ausente ou duplicado.'
    return rows[0]
s=manifesto('silver_episodios'); d=manifesto('diagnostico'); f=manifesto('friccoes'); g=manifesto('segmentacao')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.execucao_silver_id==s.execucao_id
assert f.status=='APROVADO' and f.testes==47 and f.execucao_diagnostico_id==d.execucao_id
assert g.status=='APROVADO' and g.testes==64 and g.tabelas==3 and g.execucao_friccoes_id==f.execucao_id
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_segmentacao_{U} WHERE execucao_id='{g.execucao_id}' AND status='APROVADO'")==64
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_segmentacao_{U}')==64
assert scalar(f'SELECT COUNT(*) FROM {E}')==158361 and scalar(f'SELECT COUNT(*) FROM {P}')==5000 and scalar(f'SELECT COUNT(*) FROM {L}')==5000
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('SEGMENTACAO ANTERIOR: 64/64 TESTES CONFIRMADOS')

# COMMAND ----------

filtro=f"inicio_em>='{INICIO}' AND inicio_em<'{CORTE}' AND decisao_inicial IN ('APROVADA','RECUSADA')"
qindice=f'''WITH candidatos AS (
 SELECT cliente_id,episodio_id,inicio_em,decisao_inicial,motivo_inicial,canal,
 ROW_NUMBER() OVER(PARTITION BY cliente_id ORDER BY inicio_em,episodio_id) rn
 FROM {E} WHERE {filtro})
 SELECT cliente_id,episodio_id AS episodio_indice_id,inicio_em AS indice_em,
 DATE_FORMAT(inicio_em,'yyyy-MM') AS mes_indice,decisao_inicial AS decisao_indice,motivo_inicial,canal,
 CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(inicio_em)>{JANELA} THEN 1 ELSE 0 END janela_30d_completa
 FROM candidatos WHERE rn=1'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_coorte_indice AS {qindice}')

# COMMAND ----------

dt=f'unix_timestamp(e.confirmacao_em)-unix_timestamp(i.indice_em)'
novo=f"e.episodio_id<>i.episodio_indice_id AND e.inicio_em>i.indice_em AND ({dt})>0 AND ({dt})<={JANELA}"
prev=f"e.episodio_id<>i.episodio_indice_id AND ({dt})>=-{JANELA} AND ({dt})<0"
qperfil=f'''WITH ag AS (
 SELECT i.cliente_id,
 SUM(CASE WHEN {prev} THEN 1 ELSE 0 END) confirmacoes_antes_30d,
 SUM(CASE WHEN {novo} THEN 1 ELSE 0 END) novas_confirmacoes_observadas,
 MIN(CASE WHEN {novo} THEN e.confirmacao_em END) primeira_nova_confirmacao_em
 FROM pg_coorte_indice i LEFT JOIN {E} e ON e.cliente_id=i.cliente_id
 AND e.confirmacao_em IS NOT NULL AND ({dt}) BETWEEN -{JANELA} AND {JANELA}
 GROUP BY i.cliente_id)
 SELECT i.*, a.confirmacoes_antes_30d,
 CASE WHEN a.confirmacoes_antes_30d=0 THEN '01_SEM_CONFIRMACAO_ANTERIOR'
 WHEN a.confirmacoes_antes_30d<=2 THEN '02_UMA_OU_DUAS'
 ELSE '03_TRES_OU_MAIS' END faixa_uso_anterior,
 CASE WHEN i.janela_30d_completa=1 THEN a.novas_confirmacoes_observadas END novas_confirmacoes_30d,
 CASE WHEN i.janela_30d_completa=1 THEN CASE WHEN a.novas_confirmacoes_observadas>0 THEN 1 ELSE 0 END END recorrente_30d,
 CASE WHEN i.janela_30d_completa=1 THEN a.primeira_nova_confirmacao_em END primeira_nova_confirmacao_em
 FROM pg_coorte_indice i JOIN ag a ON i.cliente_id=a.cliente_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_coorte_perfil AS {qperfil}')

# COMMAND ----------

def agregado(dimensoes):
    return f'''WITH ag AS (
 SELECT {dimensoes},COUNT(*) clientes_indice,SUM(janela_30d_completa) base_30d,
 SUM(1-janela_30d_completa) imaturos_30d,COALESCE(SUM(recorrente_30d),0) recorrentes_30d,
 COALESCE(SUM(novas_confirmacoes_30d),0) novas_confirmacoes_30d
 FROM pg_coorte_perfil GROUP BY {dimensoes})
 SELECT *,base_30d-recorrentes_30d sem_nova_confirmacao_30d,
 CAST(recorrentes_30d AS DOUBLE)/NULLIF(base_30d,0) taxa_recorrencia_30d,
 CASE WHEN base_30d<30 THEN 1 ELSE 0 END base_reduzida FROM ag'''
for v,dim in [('pg_coorte_mensal','mes_indice,decisao_indice'),('pg_coorte_uso','faixa_uso_anterior,decisao_indice')]:
    spark.sql(f'CREATE OR REPLACE TEMP VIEW {v} AS {agregado(dim)}')
# A comparação por estrato é descritiva; faixa ampla não controla diferenças residuais.
# Cliente sem índice elegível ao recorte é reportado, não imputado como não recorrente.

# COMMAND ----------

checks=[]
def teste(n,q,esp=0):
    obs=int(scalar(q)); esp=int(esp); checks.append((RUN,n,obs,esp,'APROVADO' if obs==esp else 'REPROVADO'))
V='pg_coorte_perfil'
n=scalar(f'SELECT COUNT(DISTINCT cliente_id) FROM {E} WHERE {filtro}')
teste('indices_total',f'SELECT COUNT(*) FROM {V}',n)
teste('indices_unicos',f'SELECT COUNT(*)-COUNT(DISTINCT cliente_id) FROM {V}')
teste('indices_clientes_validos',f'SELECT COUNT(*) FROM {V} i LEFT JOIN {L} c ON i.cliente_id=c.cliente_id WHERE c.cliente_id IS NULL')
teste('indice_existe',f'''SELECT COUNT(*) FROM {V} i LEFT JOIN {E} e ON i.episodio_indice_id=e.episodio_id
 WHERE e.episodio_id IS NULL OR e.cliente_id<>i.cliente_id OR e.inicio_em<>i.indice_em OR e.decisao_inicial<>i.decisao_indice''')
teste('indice_primeiro_definido',f'''SELECT COUNT(*) FROM {V} i JOIN {E} e ON i.cliente_id=e.cliente_id
 WHERE e.inicio_em>='{INICIO}' AND e.decisao_inicial IN ('APROVADA','RECUSADA')
 AND (e.inicio_em<i.indice_em OR (e.inicio_em=i.indice_em AND e.episodio_id<i.episodio_indice_id))''')
teste('indice_periodo_decisao',f"""SELECT COUNT(*) FROM {V} WHERE indice_em<'{INICIO}' OR indice_em>='{CORTE}'
 OR decisao_indice NOT IN ('APROVADA','RECUSADA') OR decisao_indice IS NULL""")
teste('maturidade',f"""SELECT COUNT(*) FROM {V} WHERE janela_30d_completa<>CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(indice_em)>{JANELA} THEN 1 ELSE 0 END""")
teste('imaturos_sem_desfecho',f'''SELECT COUNT(*) FROM {V} WHERE janela_30d_completa=0 AND
 (recorrente_30d IS NOT NULL OR novas_confirmacoes_30d IS NOT NULL OR primeira_nova_confirmacao_em IS NOT NULL)''')
teste('maduros_com_desfecho',f'''SELECT COUNT(*) FROM {V} WHERE janela_30d_completa=1 AND
 (recorrente_30d IS NULL OR novas_confirmacoes_30d IS NULL OR recorrente_30d NOT IN (0,1) OR novas_confirmacoes_30d<0)''')
teste('recorrencia_consistente',f'''SELECT COUNT(*) FROM {V} WHERE janela_30d_completa=1 AND
 ((recorrente_30d=1 AND (novas_confirmacoes_30d=0 OR primeira_nova_confirmacao_em IS NULL)) OR
 (recorrente_30d=0 AND (novas_confirmacoes_30d<>0 OR primeira_nova_confirmacao_em IS NOT NULL)))''')
teste('primeira_confirmacao_na_janela',f'''SELECT COUNT(*) FROM {V} WHERE primeira_nova_confirmacao_em IS NOT NULL
 AND (primeira_nova_confirmacao_em<=indice_em OR unix_timestamp(primeira_nova_confirmacao_em)-unix_timestamp(indice_em)>{JANELA})''')
teste('uso_anterior_dominio',f'''SELECT COUNT(*) FROM {V} WHERE confirmacoes_antes_30d<0 OR confirmacoes_antes_30d IS NULL
 OR faixa_uso_anterior IS NULL OR faixa_uso_anterior<>CASE WHEN confirmacoes_antes_30d=0 THEN '01_SEM_CONFIRMACAO_ANTERIOR'
 WHEN confirmacoes_antes_30d<=2 THEN '02_UMA_OU_DUAS' ELSE '03_TRES_OU_MAIS' END''')
# Recontagem independente com junções separadas, sem reutilizar flags calculadas na célula 3.
teste('historico_anterior_reconciliado',f'''WITH pre AS (
 SELECT i.cliente_id,COUNT(e.episodio_id) n FROM {V} i LEFT JOIN {E} e ON e.cliente_id=i.cliente_id
 AND e.episodio_id<>i.episodio_indice_id AND e.confirmacao_em<i.indice_em
 AND unix_timestamp(e.confirmacao_em)>=unix_timestamp(i.indice_em)-{JANELA}
 GROUP BY i.cliente_id)
 SELECT COUNT(*) FROM {V} i JOIN pre p ON i.cliente_id=p.cliente_id WHERE i.confirmacoes_antes_30d<>p.n''')
teste('desfecho_reconciliado',f'''WITH pos AS (
 SELECT i.cliente_id,COUNT(e.episodio_id) n,MIN(e.confirmacao_em) primeira FROM {V} i LEFT JOIN {E} e
 ON e.cliente_id=i.cliente_id AND e.episodio_id<>i.episodio_indice_id
 AND e.inicio_em>i.indice_em AND e.confirmacao_em>i.indice_em
 AND unix_timestamp(e.confirmacao_em)<=unix_timestamp(i.indice_em)+{JANELA}
 WHERE i.janela_30d_completa=1 GROUP BY i.cliente_id)
 SELECT COUNT(*) FROM {V} i JOIN pos p ON i.cliente_id=p.cliente_id
 WHERE i.novas_confirmacoes_30d<>p.n OR i.recorrente_30d<>CASE WHEN p.n>0 THEN 1 ELSE 0 END
 OR NOT (i.primeira_nova_confirmacao_em <=> p.primeira)''')
teste('origem_confirmacoes_ano',f"SELECT COUNT(*) FROM {E} WHERE confirmacao_em IS NOT NULL AND (confirmacao_em<inicio_em OR confirmacao_em>='{CORTE}')")
esperados={'clientes_indice':n,'base_30d':scalar(f'SELECT SUM(janela_30d_completa) FROM {V}'),
 'imaturos_30d':scalar(f'SELECT SUM(1-janela_30d_completa) FROM {V}'),
 'recorrentes_30d':scalar(f'SELECT COALESCE(SUM(recorrente_30d),0) FROM {V}'),
 'novas_confirmacoes_30d':scalar(f'SELECT COALESCE(SUM(novas_confirmacoes_30d),0) FROM {V}')}
for v in ['pg_coorte_mensal','pg_coorte_uso']:
    for campo,esp in esperados.items(): teste(v+'_'+campo,f'SELECT SUM({campo}) FROM {v}',esp)
    teste(v+'_particao',f'''SELECT COUNT(*) FROM {v} WHERE clientes_indice<>base_30d+imaturos_30d OR
    base_30d<>recorrentes_30d+sem_nova_confirmacao_30d OR recorrentes_30d>novas_confirmacoes_30d OR sem_nova_confirmacao_30d<0''')
    teste(v+'_taxa',f'''SELECT COUNT(*) FROM {v} WHERE (base_30d=0 AND taxa_recorrencia_30d IS NOT NULL) OR
    (base_30d>0 AND (taxa_recorrencia_30d IS NULL OR taxa_recorrencia_30d NOT BETWEEN 0 AND 1))
    OR base_reduzida<>CASE WHEN base_30d<30 THEN 1 ELSE 0 END''')
for v,keys in [('pg_coorte_mensal','mes_indice,decisao_indice'),('pg_coorte_uso','faixa_uso_anterior,decisao_indice')]:
    teste(v+'_chave',f'SELECT COUNT(*) FROM (SELECT {keys} FROM {v} GROUP BY {keys} HAVING COUNT(*)>1) x')
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks), [x for x in checks if x[-1]!='APROVADO']
print(f'RECONCILIACOES COORTES: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

views={'base_coortes':'pg_coorte_perfil','coortes_mensais':'pg_coorte_mensal','coortes_uso_anterior':'pg_coorte_uso'}
for nome,v in views.items():
    dest=f'{G}.{nome}_{U}'
    spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {v}')
    for x,y in [(dest,v),(v,dest)]:
        assert scalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0, dest
    print(dest,scalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_segmentacao_id',pf.lit(g.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_coortes_{U}')
spark.createDataFrame([(RUN,g.execucao_id,len(checks),len(views),'APROVADO')], 'execucao_id STRING, execucao_segmentacao_id STRING, testes LONG, tabelas LONG, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO'")==1
T=f'{G}.base_coortes_{U}'; H=f'{G}.coortes_mensais_{U}'; A=f'{G}.coortes_uso_anterior_{U}'
n_indice=scalar(f'SELECT COUNT(*) FROM {T}')
print('Clientes cadastrados:',5000,'| Com índice:',n_indice,'| Sem índice no recorte:',5000-n_indice)
display(spark.sql(f'''SELECT decisao_indice,COUNT(*) clientes_indice,SUM(janela_30d_completa) base_30d,
 SUM(1-janela_30d_completa) imaturos_30d,COALESCE(SUM(recorrente_30d),0) recorrentes_30d,
 ROUND(100.0*SUM(recorrente_30d)/NULLIF(SUM(janela_30d_completa),0),2) recorrencia_pct
 FROM {T} GROUP BY decisao_indice ORDER BY decisao_indice'''))
display(spark.sql(f"""SELECT faixa_uso_anterior,decisao_indice,clientes_indice,base_30d,imaturos_30d,
 recorrentes_30d,ROUND(100*taxa_recorrencia_30d,2) recorrencia_pct,base_reduzida
 FROM {A} ORDER BY faixa_uso_anterior,decisao_indice"""))
display(spark.sql(f"""SELECT mes_indice,decisao_indice,clientes_indice,base_30d,imaturos_30d,
 recorrentes_30d,ROUND(100*taxa_recorrencia_30d,2) recorrencia_pct,base_reduzida
 FROM {H} ORDER BY mes_indice,decisao_indice"""))
print('Dados sintéticos. Uma compra distinta iniciada após o índice e confirmada em até 30d indica recorrência observada; não prova retenção, efeito da recusa, churn ou impacto de CRM.')
print(f'COORTES GOLD: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)} | Clientes indice: {n_indice}')