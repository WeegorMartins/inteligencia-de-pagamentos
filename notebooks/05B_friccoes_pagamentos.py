# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'; G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'
SUFIXO='escala_5000'; E=f'{S}.episodios_{SUFIXO}'; A=f'{S}.autorizacoes_{SUFIXO}'
R=f'{G}.resumo_executivo_{SUFIXO}'; D=f'{G}.recuperacao_por_motivo_{SUFIXO}'
EXECUCAO=str(uuid4()); MARCADOR=f'{C}.manifesto_friccoes_{SUFIXO}'
def escalar(q): return spark.sql(q).first()[0]
sm=spark.table(f'{C}.manifesto_silver_episodios_{SUFIXO}').collect()
dm=spark.table(f'{C}.manifesto_diagnostico_{SUFIXO}').collect()
assert len(sm)==len(dm)==1, 'Manifestos ausentes ou duplicados'
s=sm[0]; d=dm[0]
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.tabelas==5 and d.execucao_silver_id==s.execucao_id
ad=f'{C}.auditoria_diagnostico_{SUFIXO}'
assert escalar(f"SELECT COUNT(*) FROM {ad} WHERE execucao_id='{d.execucao_id}' AND execucao_silver_id='{s.execucao_id}' AND status='APROVADO'")==34
assert escalar(f'SELECT COUNT(*) FROM {ad}')==34
assert escalar(f'SELECT COUNT(*) FROM {E}')==158361 and escalar(f'SELECT COUNT(*) FROM {A}')==164279
assert escalar(f'SELECT COUNT(*) FROM {R}')==1
spark.sql(f'DROP TABLE IF EXISTS {MARCADOR}')
print('DIAGNOSTICO ANTERIOR: 34/34 TESTES CONFIRMADOS | Origem:',d.execucao_id)

# COMMAND ----------

qmes=f'''WITH ag AS (
 SELECT DATE_FORMAT(inicio_em,'yyyy-MM') mes, canal, COUNT(*) episodios,
 SUM(CASE WHEN decisao_inicial='APROVADA' THEN 1 ELSE 0 END) aprovados_inicio,
 SUM(CASE WHEN decisao_inicial='RECUSADA' THEN 1 ELSE 0 END) recusados_inicio,
 SUM(CASE WHEN decisao_inicial='INDETERMINADA' THEN 1 ELSE 0 END) indeterminados_inicio,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN 1 ELSE 0 END) base_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) recuperados_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) confirmados_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) volume_sem_aprovacao_7d_centavos
 FROM {E} GROUP BY DATE_FORMAT(inicio_em,'yyyy-MM'),canal)
 SELECT *, aprovados_inicio+recusados_inicio AS decisoes_definidas,
 base_7d-recuperados_7d AS sem_aprovacao_7d,
 CAST(recusados_inicio AS DOUBLE)/NULLIF(aprovados_inicio+recusados_inicio,0) taxa_recusa_inicial,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_recuperacao_7d
 FROM ag'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_fric_mes AS {qmes}')

# COMMAND ----------

# Escala fixa: evita soma distribuída de DOUBLE e limita o domínio de BIGINT.
limite_escala=((1 << 63)-1)//(10**12+1)
assert 0 < escalar('SELECT SUM(decisoes_definidas) FROM pg_fric_mes') <= limite_escala, 'Volume fora do domínio de escala fixa'
qcanal='''WITH pesos AS (
 SELECT mes, SUM(decisoes_definidas) peso FROM pg_fric_mes GROUP BY mes
), ag AS (
 SELECT m.canal, SUM(m.episodios) episodios, SUM(m.aprovados_inicio) aprovados_inicio,
 SUM(m.recusados_inicio) recusados_inicio, SUM(m.indeterminados_inicio) indeterminados_inicio,
 SUM(m.decisoes_definidas) decisoes_definidas, SUM(m.base_7d) base_7d,
 SUM(m.recuperados_7d) recuperados_7d, SUM(m.confirmados_7d) confirmados_7d,
 SUM(m.sem_aprovacao_7d) sem_aprovacao_7d, SUM(m.volume_sem_aprovacao_7d_centavos) volume_sem_aprovacao_7d_centavos,
 COUNT(*) meses, SUM(CASE WHEN m.decisoes_definidas>0 THEN 1 ELSE 0 END) meses_com_suporte,
 CAST(SUM(((m.recusados_inicio * CAST(1000000000000 AS BIGINT) + (m.decisoes_definidas DIV 2))
        DIV NULLIF(m.decisoes_definidas,0)) * p.peso) AS DOUBLE)
        / NULLIF(SUM(p.peso),0) / CAST(1000000000000 AS DOUBLE) taxa_recusa_padronizada_aux
 FROM pg_fric_mes m JOIN pesos p ON m.mes=p.mes GROUP BY m.canal)
 SELECT canal,episodios,aprovados_inicio,recusados_inicio,indeterminados_inicio,decisoes_definidas,
 base_7d,recuperados_7d,confirmados_7d,sem_aprovacao_7d,volume_sem_aprovacao_7d_centavos,meses,meses_com_suporte,
 CAST(recusados_inicio AS DOUBLE)/NULLIF(decisoes_definidas,0) taxa_recusa_inicial,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_recuperacao_7d,
 CASE WHEN meses_com_suporte=12 AND meses=12 THEN taxa_recusa_padronizada_aux END taxa_recusa_padronizada
 FROM ag'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_fric_canal AS {qcanal}')

# COMMAND ----------

qmot=f'''WITH ag AS (
 SELECT canal,motivo_inicial,motivo_investigavel,COUNT(*) episodios_recusados,
 SUM(janela_7d_completa) base_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) recuperados_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) confirmados_7d,
 SUM(CASE WHEN janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) volume_sem_aprovacao_7d_centavos
 FROM {E} WHERE decisao_inicial='RECUSADA' GROUP BY canal,motivo_inicial,motivo_investigavel)
 SELECT a.*, a.base_7d-a.recuperados_7d AS sem_aprovacao_7d,
 c.decisoes_definidas AS decisoes_definidas_canal,
 CAST(a.episodios_recusados AS DOUBLE)/NULLIF(c.decisoes_definidas,0) incidencia_motivo,
 CAST(a.episodios_recusados AS DOUBLE)/NULLIF(c.recusados_inicio,0) participacao_recusas_canal,
 CAST(a.recuperados_7d AS DOUBLE)/NULLIF(a.base_7d,0) taxa_recuperacao_7d
 FROM ag a JOIN pg_fric_canal c ON a.canal=c.canal'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_fric_mot AS {qmot}')

# COMMAND ----------

qhora=f'''WITH ag AS (
 SELECT DAYOFWEEK(inicio_em) dia_semana, FLOOR(HOUR(inicio_em)/6)*6 hora_inicio_utc,canal,
 COUNT(*) episodios,
 SUM(CASE WHEN decisao_inicial IN ('APROVADA','RECUSADA') THEN 1 ELSE 0 END) decisoes_definidas,
 SUM(CASE WHEN decisao_inicial='RECUSADA' THEN 1 ELSE 0 END) recusados_inicio
 FROM {E} GROUP BY DAYOFWEEK(inicio_em),FLOOR(HOUR(inicio_em)/6)*6,canal)
 SELECT *,CAST(recusados_inicio AS DOUBLE)/NULLIF(decisoes_definidas,0) taxa_recusa_inicial,
 CASE WHEN decisoes_definidas<100 THEN 1 ELSE 0 END amostra_reduzida FROM ag'''
qloja=f'''WITH ag AS (
 SELECT estabelecimento_id,canal,COUNT(*) episodios,
 SUM(CASE WHEN decisao_inicial IN ('APROVADA','RECUSADA') THEN 1 ELSE 0 END) decisoes_definidas,
 SUM(CASE WHEN decisao_inicial='RECUSADA' THEN 1 ELSE 0 END) recusados_inicio,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 AND recuperou_7d=0 AND motivo_investigavel=1 THEN 1 ELSE 0 END) episodios_investigaveis,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 AND recuperou_7d=0 AND motivo_investigavel=1 THEN valor_centavos ELSE 0 END) volume_investigavel_centavos
 FROM {E} GROUP BY estabelecimento_id,canal)
 SELECT *,CAST(recusados_inicio AS DOUBLE)/NULLIF(decisoes_definidas,0) taxa_recusa_inicial,
 CAST(volume_investigavel_centavos AS DOUBLE)/NULLIF(SUM(volume_investigavel_centavos) OVER(),0) participacao_volume_investigavel,
 ROW_NUMBER() OVER(ORDER BY volume_investigavel_centavos DESC,estabelecimento_id,canal) posicao_volume,
 CASE WHEN decisoes_definidas<100 THEN 1 ELSE 0 END amostra_reduzida FROM ag'''
for v,q in [('pg_fric_hora',qhora),('pg_fric_loja',qloja)]:
    spark.sql(f'CREATE OR REPLACE TEMP VIEW {v} AS {q}')

# COMMAND ----------

checks=[]
def teste(nome,q,esperado):
    valor=int(escalar(q)); esperado=int(esperado)
    checks.append((EXECUCAO,nome,valor,esperado,'APROVADO' if valor==esperado else 'REPROVADO'))
for v in ['pg_fric_mes','pg_fric_canal']:
    for campo in ['episodios','aprovados_inicio','recusados_inicio','indeterminados_inicio','base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']:
        teste(f'{v}_{campo}',f'SELECT SUM({campo}) FROM {v}',escalar(f'SELECT {campo} FROM {R}'))
    teste(f'{v}_taxas_e_janelas',f'''SELECT COUNT(*) FROM {v} WHERE episodios<>aprovados_inicio+recusados_inicio+indeterminados_inicio OR base_7d>recusados_inicio OR confirmados_7d>recuperados_7d OR recuperados_7d>base_7d OR taxa_recusa_inicial NOT BETWEEN 0 AND 1 OR taxa_recuperacao_7d NOT BETWEEN 0 AND 1''',0)
teste('canais','SELECT COUNT(*) FROM pg_fric_canal',2)
teste('meses_canais','SELECT COUNT(*) FROM pg_fric_mes',24)
teste('suporte_padronizacao','SELECT COUNT(*) FROM pg_fric_canal WHERE meses<>12 OR meses_com_suporte<>12 OR taxa_recusa_padronizada IS NULL OR taxa_recusa_padronizada NOT BETWEEN 0 AND 1',0)
for campo in ['base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']:
    teste(f'motivos_{campo}',f'SELECT SUM({campo}) FROM pg_fric_mot',escalar(f'SELECT {campo} FROM {R}'))
teste('motivos_recusados','SELECT SUM(episodios_recusados) FROM pg_fric_mot',escalar(f'SELECT recusados_inicio FROM {R}'))
# Reconciliar por motivo, além do total anual.
for campo in ['episodios_recusados','base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']:
    teste(f'motivo_individual_{campo}',f'''SELECT COUNT(*) FROM (SELECT motivo_inicial,motivo_investigavel,SUM({campo}) valor FROM pg_fric_mot GROUP BY motivo_inicial,motivo_investigavel) a FULL OUTER JOIN {D} b ON a.motivo_inicial=b.motivo_inicial AND a.motivo_investigavel=b.motivo_investigavel WHERE a.motivo_inicial IS NULL OR b.motivo_inicial IS NULL OR a.valor<>b.{campo}''',0)
for v in ['pg_fric_hora','pg_fric_loja']:
    for campo in ['episodios','recusados_inicio']:
        teste(f'{v}_{campo}',f'SELECT SUM({campo}) FROM {v}',escalar(f'SELECT {campo} FROM {R}'))
    teste(f'{v}_decisoes_definidas',f'SELECT SUM(decisoes_definidas) FROM {v}',escalar(f'SELECT aprovados_inicio+recusados_inicio FROM {R}'))
    teste(f'{v}_taxa',f'SELECT COUNT(*) FROM {v} WHERE recusados_inicio>decisoes_definidas OR decisoes_definidas>episodios OR taxa_recusa_inicial NOT BETWEEN 0 AND 1',0)
for campo in ['episodios_investigaveis','volume_investigavel_centavos']:
    teste(f'loja_{campo}',f'SELECT SUM({campo}) FROM pg_fric_loja',escalar(f'SELECT {campo} FROM {R}'))
teste('hora_dominio','SELECT COUNT(*) FROM pg_fric_hora WHERE dia_semana NOT BETWEEN 1 AND 7 OR hora_inicio_utc NOT IN (0,6,12,18)',0)
teste('motivo_investigavel_volume','SELECT SUM(volume_sem_aprovacao_7d_centavos) FROM pg_fric_mot WHERE motivo_investigavel=1',escalar(f'SELECT volume_investigavel_centavos FROM {R}'))
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit)
assert all(x[-1]=='APROVADO' for x in checks), 'Falha de reconciliação; não prossiga.'
print(f'RECONCILIACOES FRICCOES: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

views={'friccoes_mensais_canal':'pg_fric_mes','friccoes_canal':'pg_fric_canal','friccoes_motivo_canal':'pg_fric_mot','friccoes_horario_canal':'pg_fric_hora','friccoes_estabelecimento_canal':'pg_fric_loja'}
for nome,v in views.items():
    dest=f'{G}.{nome}_{SUFIXO}'
    spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {v}')
    for x,y in [(dest,v),(v,dest)]:
        assert escalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0, dest
    print(dest,escalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_diagnostico_id',pf.lit(d.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_friccoes_{SUFIXO}')
spark.createDataFrame([(EXECUCAO,d.execucao_id,len(checks),len(views),'APROVADO')], 'execucao_id STRING, execucao_diagnostico_id STRING, testes LONG, tabelas LONG, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(MARCADOR)
print(f'FRICCOES GOLD: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)}')

# COMMAND ----------

assert escalar(f"SELECT COUNT(*) FROM {MARCADOR} WHERE execucao_id='{EXECUCAO}' AND status='APROVADO'")==1
print(f'FRICCOES GOLD: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)}')
display(spark.sql(f'''SELECT canal,episodios,recusados_inicio,ROUND(100*taxa_recusa_inicial,2) recusa_pct,
 ROUND(100*taxa_recusa_padronizada,2) recusa_ajustada_mes_pct,ROUND(100*taxa_recuperacao_7d,2) recuperacao_pct,
 volume_sem_aprovacao_7d_centavos/100.0 volume_sem_aprovacao_brl FROM {G}.friccoes_canal_{SUFIXO} ORDER BY canal'''))
display(spark.sql(f'''SELECT mes,canal,episodios,recusados_inicio,ROUND(100*taxa_recusa_inicial,2) recusa_pct,
 ROUND(100*taxa_recuperacao_7d,2) recuperacao_pct,volume_sem_aprovacao_7d_centavos/100.0 volume_sem_aprovacao_brl
 FROM {G}.friccoes_mensais_canal_{SUFIXO} ORDER BY mes,canal'''))
display(spark.sql(f'''SELECT canal,motivo_inicial,episodios_recusados,ROUND(100*incidencia_motivo,2) incidencia_pct,
 ROUND(100*taxa_recuperacao_7d,2) recuperacao_pct,sem_aprovacao_7d,volume_sem_aprovacao_7d_centavos/100.0 volume_sem_aprovacao_brl
 FROM {G}.friccoes_motivo_canal_{SUFIXO} ORDER BY volume_sem_aprovacao_7d_centavos DESC'''))
display(spark.sql(f'''SELECT canal,dia_semana,hora_inicio_utc,decisoes_definidas,recusados_inicio,ROUND(100*taxa_recusa_inicial,2) recusa_pct
 FROM {G}.friccoes_horario_canal_{SUFIXO} WHERE amostra_reduzida=0 ORDER BY taxa_recusa_inicial DESC LIMIT 10'''))
display(spark.sql(f'''SELECT posicao_volume,estabelecimento_id,canal,decisoes_definidas,amostra_reduzida,
 ROUND(100*taxa_recusa_inicial,2) recusa_pct,episodios_investigaveis,volume_investigavel_centavos/100.0 volume_investigavel_brl,
 ROUND(100*participacao_volume_investigavel,2) participacao_pct FROM {G}.friccoes_estabelecimento_canal_{SUFIXO} ORDER BY posicao_volume LIMIT 10'''))
print('Diagnóstico descritivo sintético. Taxas não provam causalidade. Horários UTC; volume investigável não é elegibilidade CRM nem receita.')