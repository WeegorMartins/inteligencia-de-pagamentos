# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'; G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
E=f'{S}.episodios_{U}'; L=f'{S}.clientes_{U}'; R=f'{G}.resumo_executivo_{U}'
CORTE='2026-01-01 00:00:00'; INICIO90='2025-10-03 00:00:00'; RUN=str(uuid4()); M=f'{C}.manifesto_segmentacao_{U}'
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect(); assert len(rows)==1; return rows[0]
s=manifesto('silver_episodios'); d=manifesto('diagnostico'); f=manifesto('friccoes')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.execucao_silver_id==s.execucao_id
assert f.status=='APROVADO' and f.testes==47 and f.tabelas==5 and f.execucao_diagnostico_id==d.execucao_id
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_friccoes_{U} WHERE execucao_id='{f.execucao_id}' AND status='APROVADO'")==47
assert scalar(f'SELECT COUNT(*) FROM {L}')==5000 and scalar(f'SELECT COUNT(*) FROM {E}')==158361
assert scalar(f"SELECT COUNT(*) FROM {E} WHERE inicio_em>='{CORTE}' OR fim_em>='{CORTE}' OR confirmacao_em>='{CORTE}'")==0
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('FRICCOES ANTERIORES: 47/47 CONFIRMADAS')

# COMMAND ----------

rec="decisao_inicial='RECUSADA'"; base=f'{rec} AND janela_7d_completa=1'; sem=f'{base} AND recuperou_7d=0'; inv=f'{sem} AND motivo_investigavel=1'; recente=f"unix_timestamp(inicio_em)>=unix_timestamp('{INICIO90}')"
cond={'recusados_inicio':rec,'decisoes_definidas':"decisao_inicial IN ('APROVADA','RECUSADA')",'frequencia_2025':'confirmacao_em IS NOT NULL','frequencia_90d':f"unix_timestamp(confirmacao_em)>=unix_timestamp('{INICIO90}')",'base_7d':base,'recuperados_7d':f'{base} AND recuperou_7d=1','sem_aprovacao_7d':sem,'episodios_investigaveis':inv,'episodios_90d':recente,'friccoes_investigaveis_90d':f'{recente} AND {inv}','recusas_seguranca_90d':f"{recente} AND {rec} AND motivo_inicial IN ('SUSPEITA_FRAUDE','BLOQUEIO_SEGURANCA')"}
vol={'volume_sem_aprovacao_7d_centavos':sem,'volume_investigavel_centavos':inv,'volume_investigavel_90d_centavos':f'{recente} AND {inv}'}
fin={'volume_liquido_centavos':'volume_liquido_centavos','receita_liquida_centavos':'receita_centavos','custo_centavos':'custo_centavos','perda_centavos':'perda_centavos','contribuicao_centavos':'contribuicao_centavos'}
ag=['COUNT(*) AS episodios','MAX(confirmacao_em) AS ultima_confirmacao_em']+[f'SUM(CASE WHEN {c} THEN 1 ELSE 0 END) AS {n}' for n,c in cond.items()]+[f'SUM(CASE WHEN {c} THEN valor_centavos ELSE 0 END) AS {n}' for n,c in vol.items()]+[f'SUM({c}) AS {n}' for n,c in fin.items()]
campos=['episodios']+list(cond)+list(vol)+list(fin)
qep=f'SELECT cliente_id,{", ".join(ag)} FROM {E} GROUP BY cliente_id'
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_seg_ep AS {qep}')

# COMMAND ----------

cols=', '.join(f'COALESCE(e.{x},0) AS {x}' for x in campos)
qperfil=f'''WITH base AS (
 SELECT c.cliente_id,e.ultima_confirmacao_em,CAST(FLOOR((unix_timestamp('{CORTE}')-unix_timestamp(e.ultima_confirmacao_em))/86400.0) AS INT) recencia_dias,{cols}
 FROM {L} c LEFT JOIN pg_seg_ep e ON c.cliente_id=e.cliente_id
), perf AS (
 SELECT *,CASE WHEN frequencia_2025=0 THEN 'SEM_COMPRA_CONFIRMADA'
 WHEN frequencia_90d=0 THEN 'SEM_ATIVIDADE_90D'
 WHEN frequencia_90d>=6 THEN 'RECORRENTE_90D' ELSE 'OCASIONAL_90D' END perfil_atividade,
 CASE WHEN volume_liquido_centavos>=500000 THEN 'VALOR_ALTO' ELSE 'VALOR_DEMAIS' END faixa_valor,
 CAST(recusados_inicio AS DOUBLE)/NULLIF(decisoes_definidas,0) taxa_recusa_inicial,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_recuperacao_7d FROM base)
 SELECT *,CASE
 WHEN recusas_seguranca_90d>0 THEN '01_REVISAO_SEGURANCA'
 WHEN friccoes_investigaveis_90d>0 AND perfil_atividade='SEM_COMPRA_CONFIRMADA' THEN '02_ATIVACAO_COM_FRICCAO'
 WHEN friccoes_investigaveis_90d>0 AND perfil_atividade='SEM_ATIVIDADE_90D' THEN '03_REATIVACAO_COM_FRICCAO'
 WHEN friccoes_investigaveis_90d>0 THEN '04_ATIVOS_COM_FRICCAO'
 WHEN perfil_atividade='SEM_COMPRA_CONFIRMADA' THEN '05_SEM_COMPRA_CONFIRMADA'
 WHEN perfil_atividade='SEM_ATIVIDADE_90D' THEN '06_SEM_ATIVIDADE_90D'
 WHEN perfil_atividade='RECORRENTE_90D' THEN '07_RECORRENTES'
 ELSE '08_OCASIONAIS' END segmento,
 CASE WHEN contribuicao_centavos<0 THEN 1 ELSE 0 END contribuicao_negativa FROM perf'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_seg_perfil AS {qperfil}')

# COMMAND ----------

medidas=campos+['contribuicao_negativa']; somas=', '.join(f'SUM({x}) AS {x}' for x in medidas)
qseg=f'''SELECT segmento,COUNT(*) clientes,{somas},AVG(recencia_dias) recencia_media_dias,
 CAST(COUNT(*) AS DOUBLE)/SUM(COUNT(*)) OVER() participacao_clientes,
 CAST(SUM(recusados_inicio) AS DOUBLE)/NULLIF(SUM(decisoes_definidas),0) taxa_recusa_inicial,
 CAST(SUM(recuperados_7d) AS DOUBLE)/NULLIF(SUM(base_7d),0) taxa_recuperacao_7d FROM pg_seg_perfil GROUP BY segmento'''
qrfv=f'''SELECT perfil_atividade,faixa_valor,COUNT(*) clientes,{somas},AVG(recencia_dias) recencia_media_dias FROM pg_seg_perfil GROUP BY perfil_atividade,faixa_valor'''
for v,q in [('pg_seg_resumo',qseg),('pg_seg_rfv',qrfv)]: spark.sql(f'CREATE OR REPLACE TEMP VIEW {v} AS {q}')

# COMMAND ----------

checks=[]
def teste(n,q,esp):
    obs=int(scalar(q)); esp=int(esp); checks.append((RUN,n,obs,esp,'APROVADO' if obs==esp else 'REPROVADO'))
teste('clientes','SELECT COUNT(*) FROM pg_seg_perfil',5000)
teste('chave','SELECT COUNT(*)-COUNT(DISTINCT cliente_id) FROM pg_seg_perfil',0)
teste('classificacao','SELECT COUNT(*) FROM pg_seg_perfil WHERE segmento IS NULL OR perfil_atividade IS NULL OR faixa_valor IS NULL',0)
teste('frequencia_recencia','SELECT COUNT(*) FROM pg_seg_perfil WHERE (frequencia_2025=0 AND recencia_dias IS NOT NULL) OR (frequencia_2025>0 AND (recencia_dias IS NULL OR recencia_dias<0)) OR frequencia_90d>frequencia_2025',0)
teste('janelas','SELECT COUNT(*) FROM pg_seg_perfil WHERE recuperados_7d>base_7d OR base_7d>recusados_inicio OR sem_aprovacao_7d<>base_7d-recuperados_7d OR friccoes_investigaveis_90d>episodios_investigaveis OR friccoes_investigaveis_90d>episodios_90d OR volume_investigavel_90d_centavos>volume_investigavel_centavos',0)
teste('seguranca_prioritaria',"SELECT COUNT(*) FROM pg_seg_perfil WHERE (recusas_seguranca_90d>0 AND segmento<>'01_REVISAO_SEGURANCA') OR (recusas_seguranca_90d=0 AND segmento='01_REVISAO_SEGURANCA')",0)
teste('identidade_financeira','SELECT COUNT(*) FROM pg_seg_perfil WHERE contribuicao_centavos<>receita_liquida_centavos-custo_centavos-perda_centavos',0)
for campo in ['episodios','recusados_inicio','base_7d','recuperados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos','episodios_investigaveis','volume_investigavel_centavos']+list(fin):
    teste('reconcilia_'+campo,f'SELECT SUM({campo}) FROM pg_seg_perfil',scalar(f'SELECT {campo} FROM {R}'))
for v in ['pg_seg_resumo','pg_seg_rfv']:
    teste(v+'_clientes',f'SELECT SUM(clientes) FROM {v}',5000)
    for campo in medidas: teste(v+'_'+campo,f'SELECT SUM({campo}) FROM {v}',scalar(f'SELECT SUM({campo}) FROM pg_seg_perfil'))
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks), [x for x in checks if x[-1]!='APROVADO']

# COMMAND ----------

views={'perfil_clientes':'pg_seg_perfil','segmentos_clientes':'pg_seg_resumo','matriz_rfv_clientes':'pg_seg_rfv'}
for nome,v in views.items():
    dest=f'{G}.{nome}_{U}'; spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {v}')
    for x,y in [(dest,v),(v,dest)]: assert scalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0,dest
    print(dest,scalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_friccoes_id',pf.lit(f.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_segmentacao_{U}')
spark.createDataFrame([(RUN,f.execucao_id,len(checks),len(views),'APROVADO')], 'execucao_id STRING, execucao_friccoes_id STRING, testes LONG, tabelas LONG, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO'")==1
display(spark.sql(f'''SELECT segmento,clientes,ROUND(100*participacao_clientes,2) participacao_pct,
 frequencia_90d,friccoes_investigaveis_90d,volume_investigavel_90d_centavos/100.0 volume_investigavel_90d_brl,
 contribuicao_centavos/100.0 contribuicao_anual_brl FROM {G}.segmentos_clientes_{U} ORDER BY segmento'''))
display(spark.sql(f'''SELECT perfil_atividade,faixa_valor,clientes,ROUND(recencia_media_dias,1) recencia_media_dias,
 volume_liquido_centavos/100.0 volume_liquido_brl,contribuicao_centavos/100.0 contribuicao_brl FROM {G}.matriz_rfv_clientes_{U} ORDER BY perfil_atividade,faixa_valor'''))
print('Segmentos retrospectivos sintéticos; limiares heurísticos. Revisão de segurança não implica bloqueio atual. Nenhum segmento equivale a elegibilidade CRM.')
print(f'SEGMENTACAO GOLD: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)} | Clientes: 5000')