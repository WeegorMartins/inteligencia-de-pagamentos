# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from datetime import datetime, timedelta
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'; G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
E=f'{S}.episodios_{U}'; L=f'{S}.clientes_{U}'
B=f'{G}.base_modelo_recorrencia_{U}'; H=f'{G}.perfil_temporal_modelo_recorrencia_{U}'; A=f'{G}.perfil_amostras_modelo_recorrencia_{U}'
M=f'{C}.manifesto_base_modelo_recorrencia_{U}'; RUN=str(uuid4()); VERSAO='BASE_RECORRENCIA_V1'
CORTE='2026-01-01 00:00:00'; INICIO='2025-01-01 00:00:00'; DIA=86400
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1, f'Manifesto {n} ausente ou duplicado.'
    return rows[0]
s=manifesto('silver_episodios'); d=manifesto('diagnostico'); f=manifesto('friccoes'); g=manifesto('segmentacao')
h=manifesto('coortes'); p=manifesto('priorizacao'); e=manifesto('elegibilidade'); ex=manifesto('experimento'); sim=manifesto('simulacao_crm')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.execucao_silver_id==s.execucao_id
assert f.status=='APROVADO' and f.testes==47 and f.execucao_diagnostico_id==d.execucao_id
assert g.status=='APROVADO' and g.testes==64 and g.execucao_friccoes_id==f.execucao_id
assert h.status=='APROVADO' and h.testes==31 and h.execucao_segmentacao_id==g.execucao_id
assert p.status=='APROVADO' and p.testes==60 and p.execucao_coortes_id==h.execucao_id
assert e.status=='APROVADO' and e.testes==48 and e.execucao_priorizacao_id==p.execucao_id
assert ex.status=='APROVADO' and ex.testes==35 and ex.execucao_elegibilidade_id==e.execucao_id
assert sim.status=='APROVADO' and sim.testes==36 and sim.tabelas==4 and sim.cenarios==6 and sim.repeticoes==500 and sim.execucao_experimento_id==ex.execucao_id
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_simulacao_crm_{U} WHERE execucao_id='{sim.execucao_id}' AND status='APROVADO'")==36
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_simulacao_crm_{U}')==36
assert scalar(f'SELECT COUNT(*) FROM {L}')==5000 and scalar(f'SELECT COUNT(*) FROM {E}')==158361
assert scalar(f"SELECT COUNT(*) FROM {E} WHERE inicio_em<'{INICIO}' OR inicio_em>='{CORTE}' OR confirmacao_em<inicio_em OR confirmacao_em>='{CORTE}'")==0
# Remover apenas o marcador da própria etapa. Sem manifesto, as novas tabelas não estão liberadas.
spark.sql(f'DROP TABLE IF EXISTS {M}')
datas=[(f'2025-{mes:02d}-01 00:00:00','TREINO' if mes<=8 else 'VALIDACAO' if mes<=10 else 'TESTE') for mes in range(4,13)]
# ÚNICA lista autorizada de variáveis do modelo. IDs, data, amostra e colunas de auditoria/desfecho NÃO entram.
VARIAVEIS=['episodios_30d','episodios_90d','aprovados_inicio_30d','recusados_inicio_30d',
 'decisoes_definidas_30d','recusas_investigaveis_30d','online_30d','confirmacoes_30d',
 'confirmacoes_60d','confirmacoes_90d','recencia_confirmacao_segundos',
 'valor_solicitado_confirmacoes_30d_centavos','valor_solicitado_recusas_30d_centavos']
ALVO='sem_nova_compra_30d'
print('FASE 6: 36/36 TESTES CONFIRMADOS | Protocolo temporal congelado:',VERSAO)

# COMMAND ----------

qs=' UNION ALL '.join(f"SELECT CAST('{t}' AS TIMESTAMP) data_ref, '{a}' amostra" for t,a in datas)
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ml_datas AS {qs}')
dt='unix_timestamp(e.inicio_em)-unix_timestamp(d.data_ref)'
dc='unix_timestamp(e.confirmacao_em)-unix_timestamp(d.data_ref)'
def janela(delta,n): return f'({delta}) >= -{n*DIA} AND ({delta}) < 0'
i30=janela(dt,30); i90=janela(dt,90)
c30=janela(dc,30); c60=janela(dc,60); c90=janela(dc,90)
flags={
 'episodios_30d':i30,'episodios_90d':i90,
 'aprovados_inicio_30d':f"{i30} AND e.decisao_inicial='APROVADA'",
 'recusados_inicio_30d':f"{i30} AND e.decisao_inicial='RECUSADA'",
 'decisoes_definidas_30d':f"{i30} AND e.decisao_inicial IN ('APROVADA','RECUSADA')",
 'recusas_investigaveis_30d':f"{i30} AND e.decisao_inicial='RECUSADA' AND e.motivo_investigavel=1",
 'online_30d':f"{i30} AND e.canal='ONLINE'",
 'confirmacoes_30d':c30,'confirmacoes_60d':c60,'confirmacoes_90d':c90}
ag=[f'SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) AS {nome}' for nome,cond in flags.items()]
ag+= [f'SUM(CASE WHEN {c30} THEN e.valor_centavos ELSE 0 END) AS valor_solicitado_confirmacoes_30d_centavos',
 f"SUM(CASE WHEN {i30} AND e.decisao_inicial='RECUSADA' THEN e.valor_centavos ELSE 0 END) AS valor_solicitado_recusas_30d_centavos",
 f'MAX(CASE WHEN {i90} THEN e.inicio_em END) AS ultimo_inicio_historico_em',
 f'MAX(CASE WHEN {c90} THEN e.confirmacao_em END) AS ultima_confirmacao_historica_em']
# Join limitado ao histórico; confirmação que cruza a referência é EXCLUÍDA das variáveis de confirmação.
qhist=f'''WITH hist AS (
 SELECT d.data_ref,d.amostra,e.cliente_id,{','.join(ag)}
 FROM pg_ml_datas d JOIN {E} e ON e.inicio_em<d.data_ref AND (({i90}) OR ({c90}))
 GROUP BY d.data_ref,d.amostra,e.cliente_id)
 SELECT hist.*,unix_timestamp(data_ref)-unix_timestamp(ultima_confirmacao_historica_em) recencia_confirmacao_segundos
 FROM hist WHERE confirmacoes_60d>0'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ml_historico AS {qhist}')

# COMMAND ----------

# Contagens de rótulo e timestamps de auditoria não podem ser variáveis.
qrotulo=f'''SELECT d.data_ref,e.cliente_id,COUNT(*) novas_confirmacoes_30d,
 MIN(e.confirmacao_em) primeira_nova_confirmacao_em
 FROM pg_ml_datas d JOIN {E} e ON e.inicio_em>=d.data_ref
 AND unix_timestamp(e.inicio_em)-unix_timestamp(d.data_ref)<{30*DIA}
 AND e.confirmacao_em>=d.data_ref AND unix_timestamp(e.confirmacao_em)-unix_timestamp(d.data_ref)<{30*DIA}
 GROUP BY d.data_ref,e.cliente_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ml_rotulo AS {qrotulo}')
qbase=f'''SELECT h.data_ref,h.amostra,h.cliente_id,{','.join('h.'+x for x in VARIAVEIS)},
 h.ultimo_inicio_historico_em,h.ultima_confirmacao_historica_em,
 COALESCE(r.novas_confirmacoes_30d,0) novas_confirmacoes_30d,r.primeira_nova_confirmacao_em,
 CASE WHEN r.novas_confirmacoes_30d IS NULL THEN 1 ELSE 0 END {ALVO}
 FROM pg_ml_historico h LEFT JOIN pg_ml_rotulo r ON h.cliente_id=r.cliente_id AND h.data_ref=r.data_ref'''
# Grava antes da auditoria para evitar recalcular nove janelas em cada teste.
# Gravações não atômicas entre tabelas; se falhar, não consumir sem novo manifesto.
spark.sql(f'CREATE OR REPLACE TABLE {B} USING DELTA AS {qbase}')
print('Linhas cliente-data materializadas:',scalar(f'SELECT COUNT(*) FROM {B}'))

# COMMAND ----------

# Distintos de períodos não são aditivos: um cliente pode aparecer em várias referências.
def resumo(dim):
    return f'''SELECT {dim},COUNT(*) observacoes,COUNT(DISTINCT cliente_id) clientes_distintos,
    SUM({ALVO}) sem_nova_compra,SUM(1-{ALVO}) com_nova_compra,
    COUNT(DISTINCT CASE WHEN {ALVO}=1 THEN cliente_id END) clientes_classe_1,
    COUNT(DISTINCT CASE WHEN {ALVO}=0 THEN cliente_id END) clientes_classe_0,
    SUM(CASE WHEN recusados_inicio_30d>0 THEN 1 ELSE 0 END) com_recusa_anterior,
    SUM(CASE WHEN recusados_inicio_30d>0 AND {ALVO}=1 THEN 1 ELSE 0 END) com_recusa_e_sem_compra
    FROM {B} GROUP BY {dim}'''
spark.sql(f'CREATE OR REPLACE TABLE {H} USING DELTA AS {resumo("data_ref,amostra")}')
spark.sql(f'CREATE OR REPLACE TABLE {A} USING DELTA AS {resumo("amostra")}')

# COMMAND ----------

checks=[]
def teste(n,q,esp=0):
    obs=int(scalar(q)); checks.append((RUN,n,obs,esp,'APROVADO' if obs==esp else 'REPROVADO'))
n=scalar(f'SELECT COUNT(*) FROM {B}')
teste('origem_episodio_unico',f'SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM {E}')
teste('origem_cliente_unico',f'SELECT COUNT(*)-COUNT(DISTINCT cliente_id) FROM {L}')
teste('chave_cliente_data',f'SELECT COUNT(*) FROM (SELECT cliente_id,data_ref FROM {B} GROUP BY cliente_id,data_ref HAVING COUNT(*)<>1) z')
teste('clientes_cadastrados',f'SELECT COUNT(*) FROM {B} b LEFT JOIN {L} l ON b.cliente_id=l.cliente_id WHERE l.cliente_id IS NULL')
teste('nove_referencias',f'SELECT COUNT(DISTINCT data_ref) FROM {B}',9)
teste('datas_amostras_validas',f'''SELECT COUNT(*) FROM {B} b LEFT JOIN pg_ml_datas d
 ON b.data_ref=d.data_ref AND b.amostra=d.amostra WHERE d.data_ref IS NULL''')
teste('janela_madura_e_historico_completo',f'''SELECT COUNT(*) FROM {B} WHERE
 unix_timestamp(data_ref)-{90*DIA}<unix_timestamp('{INICIO}') OR
 unix_timestamp(data_ref)+{30*DIA}>unix_timestamp('{CORTE}')''')
teste('classes_binarias',f'SELECT COUNT(*) FROM {B} WHERE {ALVO} IS NULL OR {ALVO} NOT IN (0,1)')
teste('variaveis_nao_nulas',f'SELECT COUNT(*) FROM {B} WHERE '+ ' OR '.join(f'{v} IS NULL' for v in VARIAVEIS))
teste('variaveis_nao_negativas',f'SELECT COUNT(*) FROM {B} WHERE '+ ' OR '.join(f'{v}<0' for v in VARIAVEIS))
teste('populacao_ativa_60d',f'SELECT COUNT(*) FROM {B} WHERE confirmacoes_60d<1')
teste('confirmacoes_monotonicas',f'SELECT COUNT(*) FROM {B} WHERE confirmacoes_30d>confirmacoes_60d OR confirmacoes_60d>confirmacoes_90d')
teste('episodios_monotonicos',f'SELECT COUNT(*) FROM {B} WHERE episodios_30d>episodios_90d')
teste('decisoes_definidas',f'SELECT COUNT(*) FROM {B} WHERE decisoes_definidas_30d<>aprovados_inicio_30d+recusados_inicio_30d OR decisoes_definidas_30d>episodios_30d')
teste('subconjuntos_de_episodios',f'SELECT COUNT(*) FROM {B} WHERE recusas_investigaveis_30d>recusados_inicio_30d OR online_30d>episodios_30d')
teste('recencia_vista_antes_ref',f'''SELECT COUNT(*) FROM {B} WHERE recencia_confirmacao_segundos<=0
 OR recencia_confirmacao_segundos>{60*DIA} OR ultima_confirmacao_historica_em IS NULL
 OR ultima_confirmacao_historica_em>=data_ref OR recencia_confirmacao_segundos<>unix_timestamp(data_ref)-unix_timestamp(ultima_confirmacao_historica_em)''')
teste('inicio_historico_sem_futuro',f'''SELECT COUNT(*) FROM {B} WHERE ultimo_inicio_historico_em>=data_ref
 OR (ultimo_inicio_historico_em IS NOT NULL AND unix_timestamp(data_ref)-unix_timestamp(ultimo_inicio_historico_em)>{90*DIA})
 OR (episodios_90d>0 AND ultimo_inicio_historico_em IS NULL)''')
teste('rotulo_complementar',f'''SELECT COUNT(*) FROM {B} WHERE novas_confirmacoes_30d<0 OR novas_confirmacoes_30d IS NULL
 OR ({ALVO}=1 AND (novas_confirmacoes_30d<>0 OR primeira_nova_confirmacao_em IS NOT NULL))
 OR ({ALVO}=0 AND (novas_confirmacoes_30d=0 OR primeira_nova_confirmacao_em IS NULL))''')
teste('confirmacao_rotulo_na_janela',f'''SELECT COUNT(*) FROM {B} WHERE primeira_nova_confirmacao_em IS NOT NULL
 AND (primeira_nova_confirmacao_em<data_ref OR unix_timestamp(primeira_nova_confirmacao_em)-unix_timestamp(data_ref)>={30*DIA})''')
# Oráculo de população: confirmações 60d diretamente da Silver; reconcilia a chave em ambos os sentidos.
qpop=f'''SELECT DISTINCT d.data_ref,e.cliente_id FROM pg_ml_datas d JOIN {E} e
 ON e.confirmacao_em<d.data_ref AND unix_timestamp(e.confirmacao_em)>=unix_timestamp(d.data_ref)-{60*DIA}'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ml_pop_audit AS {qpop}')
teste('populacao_faltante',f'''SELECT COUNT(*) FROM (SELECT data_ref,cliente_id FROM pg_ml_pop_audit
 EXCEPT SELECT data_ref,cliente_id FROM {B}) z''')
teste('populacao_excedente',f'''SELECT COUNT(*) FROM (SELECT data_ref,cliente_id FROM {B}
 EXCEPT SELECT data_ref,cliente_id FROM pg_ml_pop_audit) z''')
# Oráculo independente: recalcula rótulo por linha da base, com condições de fronteira explícitas no JOIN.
teste('rotulo_reconciliado_origem',f'''WITH x AS (
 SELECT b.data_ref,b.cliente_id,COUNT(e.episodio_id) n,MIN(e.confirmacao_em) primeira
 FROM {B} b LEFT JOIN {E} e ON b.cliente_id=e.cliente_id AND e.inicio_em>=b.data_ref
 AND unix_timestamp(e.inicio_em)<unix_timestamp(b.data_ref)+{30*DIA}
 AND e.confirmacao_em>=b.data_ref AND unix_timestamp(e.confirmacao_em)<unix_timestamp(b.data_ref)+{30*DIA}
 GROUP BY b.data_ref,b.cliente_id)
 SELECT COUNT(*) FROM {B} b JOIN x ON b.data_ref=x.data_ref AND b.cliente_id=x.cliente_id
 WHERE b.novas_confirmacoes_30d<>x.n OR NOT (b.primeira_nova_confirmacao_em <=> x.primeira)''')
# Oráculo de confirmação: consulta separada do histórico de inícios, somente confirmações anteriores.
teste('confirmacoes_reconciliadas_origem',f'''WITH x AS (
 SELECT b.data_ref,b.cliente_id,COUNT(e.episodio_id) n90,
 SUM(CASE WHEN unix_timestamp(e.confirmacao_em)>=unix_timestamp(b.data_ref)-{60*DIA} THEN 1 ELSE 0 END) n60,
 SUM(CASE WHEN unix_timestamp(e.confirmacao_em)>=unix_timestamp(b.data_ref)-{30*DIA} THEN 1 ELSE 0 END) n30,
 SUM(CASE WHEN unix_timestamp(e.confirmacao_em)>=unix_timestamp(b.data_ref)-{30*DIA} THEN e.valor_centavos ELSE 0 END) valor30,
 MAX(e.confirmacao_em) ultima
 FROM {B} b JOIN {E} e ON b.cliente_id=e.cliente_id AND e.confirmacao_em<b.data_ref
 AND unix_timestamp(e.confirmacao_em)>=unix_timestamp(b.data_ref)-{90*DIA} GROUP BY b.data_ref,b.cliente_id)
 SELECT COUNT(*) FROM {B} b LEFT JOIN x ON b.data_ref=x.data_ref AND b.cliente_id=x.cliente_id
 WHERE x.cliente_id IS NULL OR b.confirmacoes_90d<>x.n90 OR b.confirmacoes_60d<>x.n60
 OR b.confirmacoes_30d<>x.n30 OR b.valor_solicitado_confirmacoes_30d_centavos<>x.valor30
 OR NOT (b.ultima_confirmacao_historica_em <=> x.ultima)''')
# Oráculo dos inícios 30/90d: separa totalmente os eventos de confirmação.
teste('inicios_reconciliados_origem',f'''WITH x AS (
 SELECT b.data_ref,b.cliente_id,COUNT(e.episodio_id) n90,MAX(e.inicio_em) ultimo,
 SUM(CASE WHEN unix_timestamp(e.inicio_em)>=unix_timestamp(b.data_ref)-{30*DIA} THEN 1 ELSE 0 END) n30,
 SUM(CASE WHEN unix_timestamp(e.inicio_em)>=unix_timestamp(b.data_ref)-{30*DIA} AND e.decisao_inicial='APROVADA' THEN 1 ELSE 0 END) aprov,
 SUM(CASE WHEN unix_timestamp(e.inicio_em)>=unix_timestamp(b.data_ref)-{30*DIA} AND e.decisao_inicial='RECUSADA' THEN 1 ELSE 0 END) rec,
 SUM(CASE WHEN unix_timestamp(e.inicio_em)>=unix_timestamp(b.data_ref)-{30*DIA} AND e.decisao_inicial='RECUSADA' AND e.motivo_investigavel=1 THEN 1 ELSE 0 END) inv,
 SUM(CASE WHEN unix_timestamp(e.inicio_em)>=unix_timestamp(b.data_ref)-{30*DIA} AND e.canal='ONLINE' THEN 1 ELSE 0 END) online,
 SUM(CASE WHEN unix_timestamp(e.inicio_em)>=unix_timestamp(b.data_ref)-{30*DIA} AND e.decisao_inicial='RECUSADA' THEN e.valor_centavos ELSE 0 END) valor
 FROM {B} b LEFT JOIN {E} e ON b.cliente_id=e.cliente_id AND e.inicio_em<b.data_ref
 AND unix_timestamp(e.inicio_em)>=unix_timestamp(b.data_ref)-{90*DIA} GROUP BY b.data_ref,b.cliente_id)
 SELECT COUNT(*) FROM {B} b JOIN x ON b.data_ref=x.data_ref AND b.cliente_id=x.cliente_id
 WHERE b.episodios_90d<>x.n90 OR b.episodios_30d<>x.n30 OR b.aprovados_inicio_30d<>x.aprov
 OR b.recusados_inicio_30d<>x.rec OR b.recusas_investigaveis_30d<>x.inv OR b.online_30d<>x.online
 OR b.valor_solicitado_recusas_30d_centavos<>x.valor OR NOT (b.ultimo_inicio_historico_em <=> x.ultimo)''')
teste('periodos_sem_sobreposicao_rotulos',f'''SELECT COUNT(*) FROM pg_ml_datas a JOIN pg_ml_datas b
 ON a.data_ref<b.data_ref AND unix_timestamp(a.data_ref)+{30*DIA}>unix_timestamp(b.data_ref)''')
teste('ordem_amostras',f'''SELECT COUNT(*) FROM pg_ml_datas a JOIN pg_ml_datas b
 ON (a.amostra='TREINO' AND b.amostra IN ('VALIDACAO','TESTE') OR a.amostra='VALIDACAO' AND b.amostra='TESTE')
 AND unix_timestamp(a.data_ref)+{30*DIA}>unix_timestamp(b.data_ref)''')
teste('tres_amostras',f'SELECT COUNT(*) FROM {A}',3)
teste('nove_perfis_temporais',f'SELECT COUNT(*) FROM {H}',9)
teste('total_amostras',f'SELECT SUM(observacoes) FROM {A}',n)
teste('total_meses',f'SELECT SUM(observacoes) FROM {H}',n)
teste('classes_por_amostra',f'SELECT COUNT(*) FROM {A} WHERE observacoes<>sem_nova_compra+com_nova_compra OR com_recusa_e_sem_compra>com_recusa_anterior OR com_recusa_e_sem_compra>sem_nova_compra')
# Contrato de esquema fechado: nenhum atributo artificial, ID como feature ou resultado corrente.
esperadas={'data_ref','amostra','cliente_id',*VARIAVEIS,'ultimo_inicio_historico_em','ultima_confirmacao_historica_em',
 'novas_confirmacoes_30d','primeira_nova_confirmacao_em',ALVO}
obs=int(set(spark.table(B).columns)!=esperadas or len(VARIAVEIS)!=len(set(VARIAVEIS)))
checks.append((RUN,'contrato_fechado_variaveis',obs,0,'APROVADO' if obs==0 else 'REPROVADO'))
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks), [x for x in checks if x[-1]!='APROVADO']
print(f'RECONCILIACOES BASE TEMPORAL: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

viavel=scalar(f'SELECT COUNT(*) FROM {A} WHERE clientes_classe_0>=100 AND clientes_classe_1>=100')==3
status_modelagem='AMOSTRA_PARA_ENSAIO' if viavel else 'REVISAR_AMOSTRA'
# Garantir que o perfil persistido corresponde à base. Somente contagens inteiras, sem igualdade de floats.
for dim,t in [('data_ref,amostra',H),('amostra',A)]:
    for x,y in [(f'SELECT * FROM {t}',resumo(dim)),(resumo(dim),f'SELECT * FROM {t}')]:
        assert scalar(f'SELECT COUNT(*) FROM ({x} EXCEPT ALL {y}) z')==0,t
audit.withColumn('execucao_simulacao_id',pf.lit(sim.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_base_modelo_recorrencia_{U}')
spark.createDataFrame([(RUN,s.execucao_id,sim.execucao_id,VERSAO,len(checks),3,n,len(VARIAVEIS),status_modelagem,'APROVADO_ESTRUTURAL')],
 'execucao_id STRING, execucao_silver_id STRING, execucao_simulacao_id STRING, versao STRING, testes LONG, tabelas LONG, observacoes LONG, variaveis LONG, status_modelagem STRING, status STRING'
 ).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO_ESTRUTURAL'")==1
display(spark.sql(f'''SELECT data_ref,amostra,observacoes,clientes_distintos,sem_nova_compra,
 ROUND(100.0*sem_nova_compra/observacoes,2) sem_nova_compra_pct,com_recusa_anterior,
 ROUND(100.0*com_recusa_e_sem_compra/NULLIF(com_recusa_anterior,0),2) sem_compra_com_recusa_pct
 FROM {H} ORDER BY data_ref'''))
display(spark.sql(f'''SELECT amostra,observacoes,clientes_distintos,sem_nova_compra,com_nova_compra,
 clientes_classe_1,clientes_classe_0,ROUND(100.0*sem_nova_compra/observacoes,2) sem_nova_compra_pct
 FROM {A} ORDER BY CASE amostra WHEN 'TREINO' THEN 1 WHEN 'VALIDACAO' THEN 2 ELSE 3 END'''))
print('Dados sintéticos. Ausência de nova compra em 30d não é churn, elegibilidade CRM nem efeito de contato. Clientes repetidos entre datas: dependência temporal. Nenhum modelo treinado.')
print(f'BASE MODELO RECORRENCIA: APROVADO_ESTRUTURAL | Testes: {len(checks)} | Tabelas: 3 | Observacoes: {n} | Variaveis: {len(VARIAVEIS)} | {status_modelagem}')