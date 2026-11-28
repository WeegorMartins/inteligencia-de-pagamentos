# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from collections import defaultdict
from fractions import Fraction
from functools import reduce
from operator import add
from random import Random
from pyspark.sql import functions as F

G='workspace.pagamentos_gold'
C='workspace.pagamentos_controle'
U='escala_5000'
ESCALA=10**12
HASH='91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb'
spark.conf.set('spark.sql.session.timeZone','UTC')

checks=[]
def exigir(nome,ok,detalhe=''):
    checks.append((nome,'APROVADO' if ok else 'PENDENTE',str(detalhe)))
    print(*checks[-1],sep=' | ')
    assert ok,nome

def manifesto(n):
    rs=spark.table(f'{C}.manifesto_{n}_{U}').limit(2).collect()
    assert len(rs)==1,n
    return rs[0]

def marcadores():
    f=manifesto('friccoes'); p=manifesto('pacote_interface')
    assert f.status=='APROVADO' and f.testes==47 and f.tabelas==5
    assert p.status=='APROVADO_ESTRUTURAL' and p.sha256_pacote==HASH
    return (f.execucao_id,p.execucao_id,p.sha256_pacote)

antes=marcadores()
exigir('marcadores_antes',True,'05B e 08A aprovados, retrato original preservado')

# COMMAND ----------

qmes='''WITH ag AS (
 SELECT DATE_FORMAT(inicio_em,'yyyy-MM') mes, canal, COUNT(*) episodios,
 SUM(CASE WHEN decisao_inicial='APROVADA' THEN 1 ELSE 0 END) aprovados_inicio,
 SUM(CASE WHEN decisao_inicial='RECUSADA' THEN 1 ELSE 0 END) recusados_inicio,
 SUM(CASE WHEN decisao_inicial='INDETERMINADA' THEN 1 ELSE 0 END) indeterminados_inicio,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN 1 ELSE 0 END) base_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) recuperados_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) confirmados_7d,
 SUM(CASE WHEN decisao_inicial='RECUSADA' AND janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) volume_sem_aprovacao_7d_centavos
 FROM workspace.pagamentos_silver.episodios_escala_5000 GROUP BY DATE_FORMAT(inicio_em,'yyyy-MM'),canal)
 SELECT *, aprovados_inicio+recusados_inicio AS decisoes_definidas,
 base_7d-recuperados_7d AS sem_aprovacao_7d,
 CAST(recusados_inicio AS DOUBLE)/NULLIF(aprovados_inicio+recusados_inicio,0) taxa_recusa_inicial,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_recuperacao_7d
 FROM ag'''
query_original='''WITH pesos AS (
 SELECT mes, SUM(decisoes_definidas) peso FROM pg11b_mensal GROUP BY mes
), ag AS (
 SELECT m.canal, SUM(m.episodios) episodios, SUM(m.aprovados_inicio) aprovados_inicio,
 SUM(m.recusados_inicio) recusados_inicio, SUM(m.indeterminados_inicio) indeterminados_inicio,
 SUM(m.decisoes_definidas) decisoes_definidas, SUM(m.base_7d) base_7d,
 SUM(m.recuperados_7d) recuperados_7d, SUM(m.confirmados_7d) confirmados_7d,
 SUM(m.sem_aprovacao_7d) sem_aprovacao_7d, SUM(m.volume_sem_aprovacao_7d_centavos) volume_sem_aprovacao_7d_centavos,
 COUNT(*) meses, SUM(CASE WHEN m.decisoes_definidas>0 THEN 1 ELSE 0 END) meses_com_suporte,
 SUM(m.taxa_recusa_inicial*p.peso)/NULLIF(SUM(p.peso),0) taxa_recusa_padronizada_aux
 FROM pg11b_mensal m JOIN pesos p ON m.mes=p.mes GROUP BY m.canal)
 SELECT canal,episodios,aprovados_inicio,recusados_inicio,indeterminados_inicio,decisoes_definidas,
 base_7d,recuperados_7d,confirmados_7d,sem_aprovacao_7d,volume_sem_aprovacao_7d_centavos,meses,meses_com_suporte,
 CAST(recusados_inicio AS DOUBLE)/NULLIF(decisoes_definidas,0) taxa_recusa_inicial,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_recuperacao_7d,
 CASE WHEN meses_com_suporte=12 AND meses=12 THEN taxa_recusa_padronizada_aux END taxa_recusa_padronizada
 FROM ag'''
query_estavel='''WITH pesos AS (
 SELECT mes, SUM(decisoes_definidas) peso FROM pg11b_mensal GROUP BY mes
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
 FROM pg11b_mensal m JOIN pesos p ON m.mes=p.mes GROUP BY m.canal)
 SELECT canal,episodios,aprovados_inicio,recusados_inicio,indeterminados_inicio,decisoes_definidas,
 base_7d,recuperados_7d,confirmados_7d,sem_aprovacao_7d,volume_sem_aprovacao_7d_centavos,meses,meses_com_suporte,
 CAST(recusados_inicio AS DOUBLE)/NULLIF(decisoes_definidas,0) taxa_recusa_inicial,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_recuperacao_7d,
 CASE WHEN meses_com_suporte=12 AND meses=12 THEN taxa_recusa_padronizada_aux END taxa_recusa_padronizada
 FROM ag'''

mensal=spark.table(f'{G}.friccoes_mensais_canal_{U}')
anual=spark.table(f'{G}.friccoes_canal_{U}')
meses=mensal.limit(25).collect()
anuais=anual.limit(3).collect()
exigir('cardinalidade',len(meses)==24 and len(anuais)==2)
exigir('chaves',len({(x.mes,x.canal) for x in meses})==24 and {x.canal for x in meses}=={x.canal for x in anuais}=={'ONLINE','PRESENCIAL'} and len({x.mes for x in meses})==12)
exigir('dominio',all(0<=x.recusados_inicio<=x.decisoes_definidas and x.decisoes_definidas>0 and x.decisoes_definidas==x.aprovados_inicio+x.recusados_inicio for x in meses))
exigir('limite_bigint',0<sum(x.decisoes_definidas for x in meses)<=((1<<63)-1)//(ESCALA+1))

# Recalcula os agregados mensais diretamente da Silver, sem gravar tabelas.
def assinatura(rows,chaves):
    if isinstance(chaves,str): chaves=[chaves]
    return sorted((tuple(r[k] for k in chaves),tuple(r)) for r in rows)
recalculado=spark.sql(qmes)
exigir('esquema_mensal',[(f.name,f.dataType.simpleString()) for f in mensal.schema]==[(f.name,f.dataType.simpleString()) for f in recalculado.schema])
exigir('origem_mensal',assinatura(recalculado.limit(25).collect(),['mes','canal'])==assinatura(meses,['mes','canal']))

# COMMAND ----------

pesos=defaultdict(int)
for r in meses: pesos[r.mes]+=r.decisoes_definidas
peso_total=sum(pesos.values())
racionais={}
fixas={}
diagnostico=[]
for canal in sorted({r.canal for r in meses}):
    rows=[r for r in meses if r.canal==canal]
    exigir('suporte_'+canal,len(rows)==12 and {r.mes for r in rows}==set(pesos))
    racional=sum(Fraction(r.recusados_inicio*pesos[r.mes],r.decisoes_definidas) for r in rows)/peso_total
    termos_fixos=[((r.recusados_inicio*ESCALA+r.decisoes_definidas//2)//r.decisoes_definidas)*pesos[r.mes] for r in rows]
    fixa=Fraction(sum(termos_fixos),peso_total*ESCALA)
    termos_double=[(r.recusados_inicio/r.decisoes_definidas)*pesos[r.mes] for r in rows]
    rng=Random(20261127)
    doubles=set(); inteiros=set()
    for _ in range(10000):
        ordem=rng.sample(range(len(rows)),len(rows))
        doubles.add(reduce(add,(termos_double[i] for i in ordem),0.0)/peso_total)
        inteiros.add(sum(termos_fixos[i] for i in ordem))
    exigir('ordem_inteira_'+canal,len(inteiros)==1 and abs(fixa-racional)<=Fraction(1,2*ESCALA))
    racionais[canal]=racional; fixas[canal]=fixa
    diagnostico.append((canal,len(doubles),len(inteiros),float(max(doubles)-min(doubles)),float(abs(fixa-racional))))
display(spark.createDataFrame(diagnostico,'canal STRING, variantes_double LONG, variantes_escala_fixa LONG, amplitude_double DOUBLE, erro_escala_fixa DOUBLE'))

# COMMAND ----------

variantes=[(1,'mes',False),(2,'canal',True),(7,'mes',True)]
base=spark.createDataFrame(meses,mensal.schema)
resultados=[]; referencia=None
originais=[]
colunas=[f.name for f in anual.schema]
taxa='taxa_recusa_padronizada'
for n,chave,desc in variantes:
    ordenacao=F.col(chave).desc() if desc else F.col(chave).asc()
    base.repartition(n).sortWithinPartitions(ordenacao).createOrReplaceTempView('pg11b_mensal')
    original=spark.sql(query_original)
    candidato=spark.sql(query_estavel)
    atual=candidato.limit(3).collect()
    original_rows=original.limit(3).collect()
    esquema=[(f.name,f.dataType.simpleString()) for f in anual.schema]
    exigir(f'esquema_{n}',[(f.name,f.dataType.simpleString()) for f in candidato.schema]==esquema)
    exigir(f'linhas_{n}',len(atual)==len(original_rows)==2 and len({r.canal for r in atual})==2)
    anterior={r.canal:r for r in anuais}; orig={r.canal:r for r in original_rows}
    exigir(f'campos_exatos_{n}',all(r[c]==anterior[r.canal][c]==orig[r.canal][c] for r in atual for c in colunas if c!=taxa))
    exigir(f'precisao_{n}',all(0<=r[taxa]<=1 and abs(r[taxa]-float(racionais[r.canal]))<=1e-12 and abs(r[taxa]-float(fixas[r.canal]))<=1e-15 and abs(r[taxa]-anterior[r.canal][taxa])<=1e-12 for r in atual))
    atual_ass=assinatura(atual,'canal')
    originais.append(assinatura(original_rows,'canal'))
    if referencia is None:
        referencia=atual_ass
        # Materialização exclusivamente em memória/sessão, sem Delta persistente.
        spark.createDataFrame(atual,candidato.schema).createOrReplaceTempView('pg11b_referencia')
    exigir(f'ordem_spark_{n}',atual_ass==referencia)
    candidato.createOrReplaceTempView('pg11b_candidato')
    for x,y in [('pg11b_candidato','pg11b_referencia'),('pg11b_referencia','pg11b_candidato')]:
        dif=spark.sql(f'SELECT COUNT(*) n FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z').first()[0]
        exigir(f'except_{n}_{x}',dif==0,dif)
    for r in atual:
        resultados.append((n,r.canal,anterior[r.canal][taxa],orig[r.canal][taxa],r[taxa],abs(r[taxa]-anterior[r.canal][taxa])))
display(spark.createDataFrame(resultados,'particoes_solicitadas LONG, canal STRING, taxa_persistida DOUBLE, taxa_original DOUBLE, taxa_estavel DOUBLE, diferenca_abs DOUBLE'))

# COMMAND ----------

# Perturbação artificial apenas em memória: ausência de suporte mensal.
mes_teste=sorted(pesos)[0]
sem_suporte=(F.col('canal')=='ONLINE') & (F.col('mes')==mes_teste)
perturbado=base
for campo in ['decisoes_definidas','recusados_inicio','aprovados_inicio']:
    perturbado=perturbado.withColumn(campo,F.when(sem_suporte,F.lit(0).cast('long')).otherwise(F.col(campo)))
perturbado.createOrReplaceTempView('pg11b_mensal')
caso={r.canal:r for r in spark.sql(query_estavel).collect()}
exigir('sem_suporte',caso['ONLINE'].meses_com_suporte==11 and caso['ONLINE'][taxa] is None and caso['PRESENCIAL'][taxa] is not None)
exigir('marcadores_inalterados',marcadores()==antes)
display(spark.createDataFrame(checks,'verificacao STRING, status STRING, detalhe STRING'))
print(f'ESTABILIDADE FRICCOES: APROVADO_ISOLADO | Verificacoes: {len(checks)} | Aprovadas: {sum(x[1]=="APROVADO" for x in checks)} | Pendentes: 0')
print('Ensaio em visoes temporarias. Nenhuma tabela nem manifesto de negocio alterados. Nao demonstra a causa historica da falha ou reexecucao integral do projeto.')
