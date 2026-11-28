# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'
G='workspace.pagamentos_gold'
C='workspace.pagamentos_controle'
SUFIXO='escala_5000'
A=f'{S}.autorizacoes_{SUFIXO}'
E=f'{S}.episodios_{SUFIXO}'
F=f'{S}.eventos_financeiros_{SUFIXO}'
EXECUCAO=str(uuid4())
def escalar(q): return spark.sql(q).first()[0]
manifesto=spark.sql(f'SELECT * FROM {C}.manifesto_silver_episodios_{SUFIXO}').collect()
assert len(manifesto)==1
m=manifesto[0]
assert m.status=='APROVADO_ESTRUTURAL' and m.testes_silver==69 and m.testes_episodios==12
assert m.tentativas==164279 and m.episodios_estimados==158361
assert escalar(f'SELECT COUNT(*) FROM {A}')==m.tentativas
assert escalar(f'SELECT COUNT(*) FROM {E}')==m.episodios_estimados
assert escalar(f'SELECT COUNT(*) FROM {F}')==140257
# Invalida somente o marcador desta entrega antes de reprocessar.
spark.sql(f'DROP TABLE IF EXISTS {C}.manifesto_diagnostico_{SUFIXO}')
print('Origem aprovada:',m.execucao_id)

# COMMAND ----------

qa=f'''WITH base AS (
 SELECT DATE_FORMAT(evento_em,'yyyy-MM') mes, decisao, valor_centavos, qtd_retransmissoes FROM {A}
), ag AS (
 SELECT mes, COUNT(*) tentativas,
 SUM(CASE WHEN decisao='APROVADA' THEN 1 ELSE 0 END) aprovadas,
 SUM(CASE WHEN decisao='RECUSADA' THEN 1 ELSE 0 END) recusadas,
 SUM(CASE WHEN decisao='INDETERMINADA' THEN 1 ELSE 0 END) indeterminadas,
 SUM(valor_centavos) volume_tentativas_centavos,
 SUM(CASE WHEN decisao='APROVADA' THEN valor_centavos ELSE 0 END) volume_aprovado_centavos,
 SUM(CASE WHEN decisao='RECUSADA' THEN valor_centavos ELSE 0 END) volume_recusado_centavos,
 SUM(qtd_retransmissoes) retransmissoes
 FROM base GROUP BY mes)
 SELECT *, aprovadas+recusadas AS decisoes_definidas,
 CAST(aprovadas AS DOUBLE)/NULLIF(aprovadas+recusadas,0) AS taxa_aprovacao,
 CAST(recusadas AS DOUBLE)/NULLIF(aprovadas+recusadas,0) AS taxa_recusa,
 CAST(indeterminadas AS DOUBLE)/NULLIF(tentativas,0) AS taxa_indeterminada
 FROM ag'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_gold_autorizacoes AS {qa}')
display(spark.sql('SELECT * FROM pg_gold_autorizacoes ORDER BY mes'))

# COMMAND ----------

qe=f'''WITH base AS (
 SELECT DATE_FORMAT(inicio_em,'yyyy-MM') mes, * FROM {E}
), ag AS (
 SELECT mes, COUNT(*) episodios,
 SUM(qtd_tentativas) tentativas_associadas,
 SUM(CASE WHEN decisao_inicial='APROVADA' THEN 1 ELSE 0 END) aprovados_inicio,
 SUM(CASE WHEN decisao_inicial='RECUSADA' THEN 1 ELSE 0 END) recusados_inicio,
 SUM(CASE WHEN decisao_inicial='INDETERMINADA' THEN 1 ELSE 0 END) indeterminados_inicio,
 SUM(valor_centavos) volume_episodios_centavos,
 SUM(CASE WHEN decisao_inicial='RECUSADA' THEN valor_centavos ELSE 0 END) volume_recusado_inicio_centavos,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_24h_completa=1 THEN 1 ELSE 0 END) base_24h,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_24h_completa=1 THEN recuperou_24h ELSE 0 END) recuperados_24h,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN 1 ELSE 0 END) base_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) recuperados_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) confirmados_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) volume_sem_aprovacao_7d_centavos
 FROM base GROUP BY mes)
 SELECT *, recusados_inicio-base_7d AS sem_acompanhamento_7d,
 base_7d-recuperados_7d AS sem_aprovacao_7d,
 CAST(aprovados_inicio AS DOUBLE)/NULLIF(aprovados_inicio+recusados_inicio,0) AS taxa_aprovacao_inicial,
 CAST(recuperados_24h AS DOUBLE)/NULLIF(base_24h,0) AS taxa_recuperacao_24h,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) AS taxa_recuperacao_7d,
 CAST(confirmados_7d AS DOUBLE)/NULLIF(base_7d,0) AS taxa_confirmacao_7d
 FROM ag'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_gold_episodios AS {qe}')
display(spark.sql('SELECT * FROM pg_gold_episodios ORDER BY mes'))

# COMMAND ----------

qf=f'''WITH base AS (
 SELECT DATE_FORMAT(evento_em,'yyyy-MM') mes, * FROM {F}
), ag AS (
 SELECT mes, COUNT(*) eventos,
 SUM(CASE WHEN tipo='CONFIRMACAO' THEN 1 ELSE 0 END) confirmacoes,
 SUM(CASE WHEN tipo='REVERSAO' THEN 1 ELSE 0 END) reversoes,
 SUM(CASE WHEN tipo='PERDA' THEN 1 ELSE 0 END) eventos_perda,
 SUM(CASE WHEN tipo='CONFIRMACAO' THEN valor_centavos ELSE 0 END) volume_confirmado_centavos,
 SUM(CASE WHEN tipo='REVERSAO' THEN -valor_centavos ELSE 0 END) volume_revertido_centavos,
 SUM(valor_centavos) volume_liquido_centavos,
 SUM(receita_centavos) receita_liquida_centavos,
 SUM(custo_centavos) custo_centavos, SUM(perda_centavos) perda_centavos
 FROM base GROUP BY mes)
 SELECT *, receita_liquida_centavos-custo_centavos-perda_centavos AS contribuicao_centavos,
 CAST(receita_liquida_centavos-custo_centavos-perda_centavos AS DOUBLE)/NULLIF(volume_liquido_centavos,0) AS contribuicao_sobre_volume
 FROM ag'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_gold_financeiro AS {qf}')
display(spark.sql('SELECT * FROM pg_gold_financeiro ORDER BY mes'))

# COMMAND ----------

qr=f'''WITH ag AS (
 SELECT motivo_inicial, motivo_investigavel, COUNT(*) episodios_recusados,
 SUM(valor_centavos) volume_recusado_inicio_centavos,
 SUM(janela_7d_completa) base_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) recuperados_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) confirmados_7d,
 SUM(CASE WHEN janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) volume_sem_aprovacao_7d_centavos
 FROM {E} WHERE decisao_inicial='RECUSADA' GROUP BY motivo_inicial,motivo_investigavel)
 SELECT *, base_7d-recuperados_7d AS sem_aprovacao_7d,
 CAST(episodios_recusados AS DOUBLE)/NULLIF(SUM(episodios_recusados) OVER (),0) AS participacao_recusas,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) AS taxa_recuperacao_7d,
 CAST(confirmados_7d AS DOUBLE)/NULLIF(base_7d,0) AS taxa_confirmacao_7d
 FROM ag'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_gold_motivos AS {qr}')
display(spark.sql('SELECT * FROM pg_gold_motivos ORDER BY volume_sem_aprovacao_7d_centavos DESC'))

# COMMAND ----------

qres='''WITH a AS (SELECT SUM(tentativas) tentativas,SUM(aprovadas) aprovadas,SUM(recusadas) recusadas,
 SUM(indeterminadas) indeterminadas,SUM(retransmissoes) retransmissoes,
 SUM(volume_recusado_centavos) volume_tentativas_recusadas_centavos FROM pg_gold_autorizacoes),
 e AS (SELECT SUM(episodios) episodios,SUM(aprovados_inicio) aprovados_inicio,SUM(recusados_inicio) recusados_inicio,
 SUM(indeterminados_inicio) indeterminados_inicio,SUM(base_7d) base_7d,SUM(recuperados_7d) recuperados_7d,
 SUM(confirmados_7d) confirmados_7d,SUM(sem_aprovacao_7d) sem_aprovacao_7d,
 SUM(volume_recusado_inicio_centavos) volume_recusado_inicio_centavos,
 SUM(volume_sem_aprovacao_7d_centavos) volume_sem_aprovacao_7d_centavos FROM pg_gold_episodios),
 f AS (SELECT SUM(volume_confirmado_centavos) volume_confirmado_centavos,SUM(volume_revertido_centavos) volume_revertido_centavos,
 SUM(volume_liquido_centavos) volume_liquido_centavos,SUM(receita_liquida_centavos) receita_liquida_centavos,
 SUM(custo_centavos) custo_centavos,SUM(perda_centavos) perda_centavos,SUM(contribuicao_centavos) contribuicao_centavos FROM pg_gold_financeiro),
 r AS (SELECT SUM(CASE WHEN motivo_investigavel=1 THEN volume_sem_aprovacao_7d_centavos ELSE 0 END) volume_investigavel_centavos,
 SUM(CASE WHEN motivo_investigavel=1 THEN sem_aprovacao_7d ELSE 0 END) episodios_investigaveis FROM pg_gold_motivos)
 SELECT a.*,e.*,f.*,r.*,
 CAST(a.aprovadas AS DOUBLE)/NULLIF(a.aprovadas+a.recusadas,0) taxa_aprovacao,
 CAST(e.aprovados_inicio AS DOUBLE)/NULLIF(e.aprovados_inicio+e.recusados_inicio,0) taxa_aprovacao_inicial,
 CAST(e.recuperados_7d AS DOUBLE)/NULLIF(e.base_7d,0) taxa_recuperacao_7d,
 CAST(e.confirmados_7d AS DOUBLE)/NULLIF(e.base_7d,0) taxa_confirmacao_7d
 FROM a CROSS JOIN e CROSS JOIN f CROSS JOIN r'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_gold_resumo AS {qres}')

# COMMAND ----------

checks=[]
def teste(nome,consulta,esperado):
    valor=int(escalar(consulta)); esperado=int(esperado)
    checks.append((EXECUCAO,nome,valor,esperado,'APROVADO' if valor==esperado else 'REPROVADO'))
for v in ['autorizacoes','episodios','financeiro']:
    teste(f'{v}_meses',f'SELECT COUNT(*) FROM pg_gold_{v}',12)
    teste(f'{v}_mes_unico',f'SELECT COUNT(*)-COUNT(DISTINCT mes) FROM pg_gold_{v}',0)
for campo,valor in [('tentativas',164279),('retransmissoes',1969),('episodios',158361),('recusados_inicio',19655),('base_7d',19121),('recuperados_7d',3051),('confirmados_7d',2980),('sem_aprovacao_7d',16070),('volume_sem_aprovacao_7d_centavos',303104900)]:
    teste(campo,f'SELECT {campo} FROM pg_gold_resumo',valor)
teste('particao_tentativas','SELECT COUNT(*) FROM pg_gold_autorizacoes WHERE tentativas<>aprovadas+recusadas+indeterminadas',0)
teste('particao_episodios','SELECT COUNT(*) FROM pg_gold_episodios WHERE episodios<>aprovados_inicio+recusados_inicio+indeterminados_inicio',0)
teste('janelas_validas','SELECT COUNT(*) FROM pg_gold_episodios WHERE base_7d>base_24h OR base_24h>recusados_inicio OR recuperados_24h>base_24h OR recuperados_7d>base_7d OR confirmados_7d>recuperados_7d',0)
teste('tentativas_em_episodios','SELECT SUM(tentativas_associadas) FROM pg_gold_episodios',164279)
teste('eventos_financeiros','SELECT SUM(eventos) FROM pg_gold_financeiro',140257)
teste('particao_financeiro','SELECT COUNT(*) FROM pg_gold_financeiro WHERE eventos<>confirmacoes+reversoes+eventos_perda OR volume_liquido_centavos<>volume_confirmado_centavos-volume_revertido_centavos',0)
for campo,origem in [('volume_liquido_centavos','valor_centavos'),('receita_liquida_centavos','receita_centavos'),('custo_centavos','custo_centavos'),('perda_centavos','perda_centavos'),('contribuicao_centavos','receita_centavos-custo_centavos-perda_centavos')]:
    teste(f'reconcilia_{campo}',f'SELECT {campo} FROM pg_gold_resumo',escalar(f'SELECT SUM({origem}) FROM {F}'))
for campo in ['base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']:
    teste(f'motivos_{campo}',f'SELECT SUM({campo}) FROM pg_gold_motivos',escalar(f'SELECT {campo} FROM pg_gold_resumo'))
teste('motivos_recusados','SELECT SUM(episodios_recusados) FROM pg_gold_motivos',19655)
teste('dominio_motivos','SELECT COUNT(*) FROM pg_gold_motivos',7)
teste('volume_recusado_tentativas','SELECT volume_tentativas_recusadas_centavos FROM pg_gold_resumo',escalar(f"SELECT SUM(valor_centavos) FROM {A} WHERE decisao='RECUSADA'"))
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit)
assert all(x[-1]=='APROVADO' for x in checks),'Falha de qualidade: não execute a próxima célula.'
print(f'RECONCILIACOES GOLD: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

from pyspark.sql import functions as pf
views={'autorizacoes_mensais':'pg_gold_autorizacoes','episodios_mensais':'pg_gold_episodios',
       'financeiro_mensal':'pg_gold_financeiro','recuperacao_por_motivo':'pg_gold_motivos','resumo_executivo':'pg_gold_resumo'}
for nome,visao in views.items():
    dest=f'{G}.{nome}_{SUFIXO}'
    spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {visao}')
    for x,y in [(dest,visao),(visao,dest)]:
        assert escalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0, f'Divergência: {dest}'
    print(dest, escalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_silver_id',pf.lit(m.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_diagnostico_{SUFIXO}')
spark.createDataFrame([(EXECUCAO,m.execucao_id,len(checks),len(views),'APROVADO')],
 'execucao_id STRING, execucao_silver_id STRING, testes LONG, tabelas LONG, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.manifesto_diagnostico_{SUFIXO}')
print(f'DIAGNOSTICO GOLD: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)}')

# COMMAND ----------

display(spark.sql(f'''SELECT tentativas, aprovadas, recusadas, indeterminadas, episodios, recusados_inicio,
 ROUND(100*taxa_aprovacao,2) aprovacao_pct, ROUND(100*taxa_aprovacao_inicial,2) aprovacao_inicial_pct,
 base_7d, recuperados_7d, confirmados_7d, sem_aprovacao_7d,
 ROUND(100*taxa_recuperacao_7d,2) recuperacao_7d_pct, ROUND(100*taxa_confirmacao_7d,2) confirmacao_7d_pct,
 volume_tentativas_recusadas_centavos/100.0 volume_tentativas_recusadas_brl,
 volume_recusado_inicio_centavos/100.0 volume_episodios_recusados_brl,
 volume_sem_aprovacao_7d_centavos/100.0 volume_sem_aprovacao_7d_brl,
 episodios_investigaveis, volume_investigavel_centavos/100.0 volume_investigavel_brl
 FROM {G}.resumo_executivo_{SUFIXO}'''))
display(spark.sql(f'''SELECT volume_confirmado_centavos/100.0 volume_confirmado_brl,
 volume_revertido_centavos/100.0 volume_revertido_brl,volume_liquido_centavos/100.0 volume_liquido_brl,
 receita_liquida_centavos/100.0 receita_liquida_brl,custo_centavos/100.0 custos_brl,
 perda_centavos/100.0 perdas_brl,contribuicao_centavos/100.0 contribuicao_brl FROM {G}.resumo_executivo_{SUFIXO}'''))
display(spark.sql(f'''SELECT motivo_inicial,motivo_investigavel,episodios_recusados,base_7d,recuperados_7d,
 ROUND(100*taxa_recuperacao_7d,2) recuperacao_pct,sem_aprovacao_7d,
 volume_sem_aprovacao_7d_centavos/100.0 volume_sem_aprovacao_brl
 FROM {G}.recuperacao_por_motivo_{SUFIXO} ORDER BY volume_sem_aprovacao_7d_centavos DESC'''))
print('Resultados retrospectivos sintéticos. Não representam receita perdida, elegibilidade CRM ou efeito causal de uma intervenção.')