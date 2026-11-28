# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from statistics import NormalDist
from math import sqrt, ceil
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'; G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
E=f'{S}.episodios_{U}'; VINC=f'{S}.vinculos_episodios_{U}'; F=f'{S}.eventos_financeiros_{U}'
I=f'{G}.indices_piloto_crm_{U}'; EL=f'{G}.elegibilidade_crm_{U}'
RUN=str(uuid4()); M=f'{C}.manifesto_experimento_{U}'
CORTE='2026-01-01 00:00:00'; JANELA=30*86400
PROTOCOLO='PILOTO_DESBLOQUEIO_V1'; SEMENTE='20261126_V1'; ALFA=0.05; PODER=0.80
# Limiar gerencial líquido por episódio: R$ 0,25 = R$ 250 por mil.
# Premissa de projeto, não estimativa econômica nem efeito observado.
META_LIQUIDA_BRL=0.25; CUSTO_ORIENTACAO_CENTAVOS=20
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1, f'Manifesto {n} ausente ou duplicado.'
    return rows[0]
s=manifesto('silver_episodios'); d=manifesto('diagnostico'); f=manifesto('friccoes')
g=manifesto('segmentacao'); h=manifesto('coortes'); p=manifesto('priorizacao'); e=manifesto('elegibilidade')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.execucao_silver_id==s.execucao_id
assert f.status=='APROVADO' and f.testes==47 and f.execucao_diagnostico_id==d.execucao_id
assert g.status=='APROVADO' and g.testes==64 and g.execucao_friccoes_id==f.execucao_id
assert h.status=='APROVADO' and h.testes==31 and h.execucao_segmentacao_id==g.execucao_id
assert p.status=='APROVADO' and p.testes==60 and p.execucao_coortes_id==h.execucao_id
assert e.status=='APROVADO' and e.testes==48 and e.tabelas==3 and e.execucao_priorizacao_id==p.execucao_id
assert e.indices==1046 and e.indices_maduros==1038 and e.politica_versao=='CRM_SINTETICO_V1'
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_elegibilidade_{U} WHERE execucao_id='{e.execucao_id}' AND status='APROVADO'")==48
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_elegibilidade_{U}')==48
assert scalar(f'SELECT COUNT(*) FROM {I}')==1046 and scalar(f'SELECT COUNT(*) FROM {I} WHERE janela_30d_completa=1')==1038
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('ELEGIBILIDADE ANTERIOR: 48/48 TESTES CONFIRMADOS')

# COMMAND ----------

qaloc=f'''WITH base AS (
 SELECT cliente_id,episodio_id,cartao_id,indice_em,motivo_inicial,regra_id,valor_centavos,
 canal_crm_simulado,faixa_uso_anterior,confirmacoes_antes_30d,politica_versao,acao_simulada,
 CONCAT(canal_crm_simulado,'|',faixa_uso_anterior) estrato,
 SHA2(CONCAT('{SEMENTE}','|',cliente_id),256) chave_sorteio
 FROM {I} WHERE janela_30d_completa=1
), tam AS (SELECT estrato,COUNT(*) n_estrato FROM base GROUP BY estrato),
 vagas AS (
 SELECT *,SUM(CASE WHEN n_estrato%2=1 THEN 1 ELSE 0 END)
 OVER(ORDER BY estrato ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ordem_impares FROM tam
), ord AS (
 SELECT b.*,v.n_estrato,CAST(FLOOR(v.n_estrato/2) AS BIGINT)+
 CASE WHEN v.n_estrato%2=1 AND v.ordem_impares%2=1 THEN 1 ELSE 0 END n_tratamento_estrato,
 ROW_NUMBER() OVER(PARTITION BY b.estrato ORDER BY b.chave_sorteio,b.cliente_id) ordem_estrato
 FROM base b JOIN vagas v ON b.estrato=v.estrato
)
 SELECT *,CASE WHEN ordem_estrato<=n_tratamento_estrato THEN 'TRATAMENTO_SIMULADO' ELSE 'CONTROLE_SIMULADO' END grupo,
 '{SEMENTE}' semente,'{PROTOCOLO}' protocolo
 FROM ord'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_exp_atribuicao AS {qaloc}')
qeq='''WITH ag AS (
 SELECT estrato,COUNT(*) clientes,
 SUM(CASE WHEN grupo='TRATAMENTO_SIMULADO' THEN 1 ELSE 0 END) tratamento,
 SUM(CASE WHEN grupo='CONTROLE_SIMULADO' THEN 1 ELSE 0 END) controle,
 SUM(CASE WHEN grupo='TRATAMENTO_SIMULADO' THEN valor_centavos ELSE 0 END) valor_tratamento_centavos,
 SUM(CASE WHEN grupo='CONTROLE_SIMULADO' THEN valor_centavos ELSE 0 END) valor_controle_centavos,
 SUM(CASE WHEN grupo='TRATAMENTO_SIMULADO' THEN confirmacoes_antes_30d ELSE 0 END) historico_tratamento,
 SUM(CASE WHEN grupo='CONTROLE_SIMULADO' THEN confirmacoes_antes_30d ELSE 0 END) historico_controle
 FROM pg_exp_atribuicao GROUP BY estrato)
 SELECT *,CAST(tratamento AS DOUBLE)/NULLIF(clientes,0) fracao_tratamento,
 CAST(valor_tratamento_centavos AS DOUBLE)/NULLIF(tratamento,0)/100 valor_medio_tratamento_brl,
 CAST(valor_controle_centavos AS DOUBLE)/NULLIF(controle,0)/100 valor_medio_controle_brl
 FROM ag'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_exp_equilibrio AS {qeq}')

# COMMAND ----------

tempo=f"f.evento_em>i.indice_em AND unix_timestamp(f.evento_em)-unix_timestamp(i.indice_em)<={JANELA}"
nova=f"e.episodio_id<>i.episodio_id AND e.inicio_em>i.indice_em AND e.confirmacao_em>i.indice_em AND unix_timestamp(e.confirmacao_em)-unix_timestamp(i.indice_em)<={JANELA}"
qref=f'''WITH base AS (SELECT cliente_id,episodio_id,indice_em,valor_centavos FROM {I} WHERE janela_30d_completa=1),
 fin AS (
 SELECT i.episodio_id,COUNT(f.evento_financeiro_id) eventos_financeiros_30d,
 COALESCE(SUM(f.valor_centavos),0) volume_liquido_30d_centavos,
 COALESCE(SUM(f.receita_centavos),0) receita_30d_centavos,
 COALESCE(SUM(f.custo_centavos),0) custo_30d_centavos,
 COALESCE(SUM(f.perda_centavos),0) perda_30d_centavos
 FROM base i LEFT JOIN {VINC} v ON i.episodio_id=v.episodio_id
 LEFT JOIN {F} f ON v.tentativa_id=f.tentativa_id AND {tempo}
 GROUP BY i.episodio_id),
 rec AS (
 SELECT i.episodio_id,COUNT(e.episodio_id) confirmacoes_distintas_30d
 FROM base i LEFT JOIN {E} e ON i.cliente_id=e.cliente_id AND {nova} GROUP BY i.episodio_id)
 SELECT i.*,e.recuperou_7d AS aprovou_7d,e.confirmou_7d,
 CASE WHEN e.aprovacao_em>i.indice_em AND unix_timestamp(e.aprovacao_em)-unix_timestamp(i.indice_em)<={JANELA} THEN 1 ELSE 0 END aprovou_30d,
 CASE WHEN e.confirmacao_em>i.indice_em AND unix_timestamp(e.confirmacao_em)-unix_timestamp(i.indice_em)<={JANELA} THEN 1 ELSE 0 END confirmou_30d,
 rec.confirmacoes_distintas_30d,CASE WHEN rec.confirmacoes_distintas_30d>0 THEN 1 ELSE 0 END recorrente_30d,
 fin.eventos_financeiros_30d,fin.volume_liquido_30d_centavos,fin.receita_30d_centavos,fin.custo_30d_centavos,fin.perda_30d_centavos,
 fin.receita_30d_centavos-fin.custo_30d_centavos-fin.perda_30d_centavos contribuicao_30d_centavos
 FROM base i JOIN {E} e ON i.episodio_id=e.episodio_id JOIN fin ON i.episodio_id=fin.episodio_id
 JOIN rec ON i.episodio_id=rec.episodio_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_exp_referencia AS {qref}')

# COMMAND ----------

stats=spark.sql('''SELECT COUNT(*) n,SUM(confirmou_7d) confirmadas,SUM(recorrente_30d) recorrentes,
 SUM(contribuicao_30d_centavos) soma,
 SUM(CASE WHEN contribuicao_30d_centavos<>0 THEN 1 ELSE 0 END) contribuicoes_nao_zero,
 SUM(CAST(contribuicao_30d_centavos AS DECIMAL(20,0))*CAST(contribuicao_30d_centavos AS DECIMAL(20,0))) soma2
 FROM pg_exp_referencia''').first()
n,conf,rec,soma,n_nonzero,soma2=map(int,stats)
nt=scalar("SELECT COUNT(*) FROM pg_exp_atribuicao WHERE grupo='TRATAMENTO_SIMULADO'")
nc=n-nt; n_min=min(nt,nc)
assert n==1038 and nt==nc==519 and n>1
p0=conf/n; p_rec=rec/n
sigma=sqrt(max(0,(soma2-soma*soma/n)/(n-1)))/100
media_brl=soma/n/100
za=NormalDist().inv_cdf(1-ALFA/2); zb=NormalDist().inv_cdf(PODER)
# Comparação de proporções independentes: aproximação normal, não teste exato.
def n_binario(p,delta):
    assert 0<=p<1 and 0<delta<=1-p
    p1=p+delta; pm=(p+p1)/2
    return (za*sqrt(2*pm*(1-pm))+zb*sqrt(p*(1-p)+p1*(1-p1)))**2/delta**2
def mde_binario(p,n_arm):
    lo=0.; hi=1-p
    if n_binario(p,hi)>n_arm:return None
    for _ in range(80):
        mid=(lo+hi)/2
        if n_binario(p,mid)>n_arm:lo=mid
        else:hi=mid
    return hi
def n_fin(delta):
    return 2*((za+zb)*sigma/delta)**2
mde_fin=(za+zb)*sigma*sqrt(2/n_min)
linhas=[]
# Limites diagnósticos conservadores, não critérios universais: a aproximação normal
# não será declarada suficiente com menos de 10 sucessos/não sucessos esperados por braço
# ou menos de 20 contribuições não nulas esperadas por braço na referência financeira.
# A mudança de taxa pode alterar fortemente a variância de contribuição.
for met,pb,ds in [('CONFIRMACAO_7D',p0,[.01,.03,.05]),('RECORRENCIA_30D',p_rec,[.03,.05,.10])]:
    mde=mde_binario(pb,n_min)
    suporte=min(pb,1-pb)*n_min
    fragil=suporte<10
    status='NAO_CONCLUSIVA_EVENTOS_RAROS' if fragil else 'APROXIMACAO_PRELIMINAR'
    for delta in ds:
        if pb+delta<=1:
            req=max(2,ceil(n_binario(pb,delta)))
            linhas.append((met,'PONTOS_PERCENTUAIS',pb*100,None,delta*100,mde*100 if mde is not None else None,
                           req,req*2,n_min,None if fragil else int(n_min>=req),suporte,status,ALFA,PODER))
suporte_fin=n_nonzero/n*n_min
fragil_fin=suporte_fin<20
for delta in [.10,META_LIQUIDA_BRL,.50]:
    req=max(2,ceil(n_fin(delta)))
    linhas.append(('CONTRIBUICAO_LIQUIDA_30D','BRL_POR_INDICE',media_brl,sigma,delta,mde_fin,
                   req,req*2,n_min,None if fragil_fin else int(n_min>=req),suporte_fin,
                   'NAO_CONCLUSIVA_EVENTOS_RAROS' if fragil_fin else 'APROXIMACAO_PRELIMINAR',ALFA,PODER))
schema='metrica STRING, unidade STRING, referencia_historica DOUBLE, desvio_padrao_brl DOUBLE, efeito_alvo DOUBLE, mde_teorico DOUBLE, n_teorico_por_grupo LONG, n_teorico_total LONG, n_disponivel_por_grupo LONG, amostra_suficiente_aprox LONG, eventos_esperados_por_grupo DOUBLE, conclusao_planejamento STRING, alfa DOUBLE, poder DOUBLE'
dimensionamento=spark.createDataFrame(linhas,schema)
dimensionamento.createOrReplaceTempView('pg_exp_dimensionamento')
# Custo hipotético de R$0,20 por atribuído ao tratamento incluído futuramente em ITT.
# A meta líquida de R$0,25 não é a diferença de custo: é a meta APÓS custo.
# MDE é tamanho de efeito detectável aproximado, não previsão do efeito.

# COMMAND ----------

checks=[]
def teste(n,q,esp=0):
    obs=int(scalar(q)); esp=int(esp); checks.append((RUN,n,obs,esp,'APROVADO' if obs==esp else 'REPROVADO'))
A='pg_exp_atribuicao'; Q='pg_exp_equilibrio'; B='pg_exp_referencia'; D='pg_exp_dimensionamento'
teste('atribuicoes_total',f'SELECT COUNT(*) FROM {A}',1038)
teste('atribuicoes_cliente_unico',f'SELECT COUNT(*)-COUNT(DISTINCT cliente_id) FROM {A}')
teste('atribuicoes_episodio_unico',f'SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM {A}')
teste('controle',f"SELECT COUNT(*) FROM {A} WHERE grupo='CONTROLE_SIMULADO'",519)
teste('tratamento',f"SELECT COUNT(*) FROM {A} WHERE grupo='TRATAMENTO_SIMULADO'",519)
teste('todos_maduros',f'''SELECT COUNT(*) FROM {A} a LEFT JOIN {I} i ON a.episodio_id=i.episodio_id
 WHERE i.episodio_id IS NULL OR i.janela_30d_completa<>1 OR i.cliente_id<>a.cliente_id
 OR i.indice_em<>a.indice_em OR i.canal_crm_simulado<>a.canal_crm_simulado OR i.faixa_uso_anterior<>a.faixa_uso_anterior''')
teste('maduros_sem_atribuicao',f'''SELECT COUNT(*) FROM {I} i LEFT JOIN {A} a ON i.episodio_id=a.episodio_id
 WHERE i.janela_30d_completa=1 AND a.episodio_id IS NULL''')
teste('protecao_elegibilidade',f'''SELECT COUNT(*) FROM {A} a LEFT JOIN {EL} e ON a.episodio_id=e.episodio_id
 WHERE e.episodio_id IS NULL OR e.elegivel_simulacao<>1 OR e.indice_selecionado<>1 OR e.base_piloto_30d<>1
 OR e.cartoes_bloqueados<>0 OR e.sinais_seguranca_30d<>0 OR a.motivo_inicial<>'CARTAO_NAO_DESBLOQUEADO' ''')
teste('semente_e_protocolo',f"SELECT COUNT(*) FROM {A} WHERE semente<>'{SEMENTE}' OR protocolo<>'{PROTOCOLO}' OR chave_sorteio<>SHA2(CONCAT('{SEMENTE}','|',cliente_id),256)")
teste('ordem_unica',f'SELECT COUNT(*) FROM (SELECT estrato,ordem_estrato FROM {A} GROUP BY estrato,ordem_estrato HAVING COUNT(*)>1) x')
teste('regra_atribuicao',f"""SELECT COUNT(*) FROM {A} WHERE grupo<>CASE WHEN ordem_estrato<=n_tratamento_estrato THEN 'TRATAMENTO_SIMULADO' ELSE 'CONTROLE_SIMULADO' END
 OR ordem_estrato<1 OR ordem_estrato>n_estrato""")
teste('reproducao',f'SELECT COUNT(*) FROM (SELECT cliente_id,grupo FROM {A} EXCEPT SELECT cliente_id,grupo FROM ({qaloc}) z) q')
teste('estratos',f'SELECT COUNT(*) FROM {Q}',4)
teste('estratos_tamanho',f'SELECT COUNT(*) FROM {Q} WHERE clientes<>tratamento+controle OR ABS(tratamento-controle)>1 OR tratamento=0 OR controle=0')
teste('equilibrio_total',f'SELECT SUM(clientes) FROM {Q}',1038)
teste('equilibrio_tratamento',f'SELECT SUM(tratamento) FROM {Q}',519)
teste('equilibrio_controle',f'SELECT SUM(controle) FROM {Q}',519)
teste('referencia_total',f'SELECT COUNT(*) FROM {B}',1038)
teste('referencia_chave',f'SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM {B}')
teste('referencia_clientes',f'SELECT COUNT(*)-COUNT(DISTINCT cliente_id) FROM {B}')
teste('referencia_origem',f'''SELECT COUNT(*) FROM {B} r LEFT JOIN {I} i ON r.episodio_id=i.episodio_id
 WHERE i.episodio_id IS NULL OR i.janela_30d_completa<>1 OR i.indice_em<>r.indice_em OR i.cliente_id<>r.cliente_id''')
teste('desfechos_dominio',f'''SELECT COUNT(*) FROM {B} WHERE aprovou_7d NOT IN (0,1) OR confirmou_7d NOT IN (0,1)
 OR aprovou_30d NOT IN (0,1) OR confirmou_30d NOT IN (0,1) OR recorrente_30d NOT IN (0,1)
 OR confirmou_7d>aprovou_7d OR aprovou_7d>aprovou_30d OR confirmou_7d>confirmou_30d OR confirmou_30d>aprovou_30d
 OR recorrente_30d<>CASE WHEN confirmacoes_distintas_30d>0 THEN 1 ELSE 0 END''')
teste('desfechos_7d_origem',f'''SELECT COUNT(*) FROM {B} r JOIN {E} e ON r.episodio_id=e.episodio_id
 WHERE r.aprovou_7d<>e.recuperou_7d OR r.confirmou_7d<>e.confirmou_7d OR e.janela_7d_completa<>1''')
teste('identidade_financeira',f'''SELECT COUNT(*) FROM {B} WHERE contribuicao_30d_centavos<>receita_30d_centavos-custo_30d_centavos-perda_30d_centavos
 OR volume_liquido_30d_centavos<0 OR custo_30d_centavos<0 OR perda_30d_centavos<0''')
teste('financeiro_sem_confirmacao',f'''SELECT COUNT(*) FROM {B} WHERE confirmou_30d=0 AND (eventos_financeiros_30d<>0 OR contribuicao_30d_centavos<>0 OR volume_liquido_30d_centavos<>0)''')
# Reconciliação em grão de evento, sem usar os valores já agregados do episódio.
qledger=f'''SELECT COUNT(f.evento_financeiro_id) eventos_financeiros_30d,
 COALESCE(SUM(f.valor_centavos),0) volume_liquido_30d_centavos,
 COALESCE(SUM(f.receita_centavos),0) receita_30d_centavos,
 COALESCE(SUM(f.custo_centavos),0) custo_30d_centavos,
 COALESCE(SUM(f.perda_centavos),0) perda_30d_centavos
 FROM {I} i JOIN {VINC} v ON i.episodio_id=v.episodio_id
 JOIN {F} f ON v.tentativa_id=f.tentativa_id AND {tempo} WHERE i.janela_30d_completa=1'''
for k,esp in zip(['eventos_financeiros_30d','volume_liquido_30d_centavos','receita_30d_centavos','custo_30d_centavos','perda_30d_centavos'],spark.sql(qledger).first()):
    teste('ledger_'+k,f'SELECT SUM({k}) FROM {B}',esp)
teste('recorrencia_recontagem',f'''WITH ag AS (SELECT i.episodio_id,COUNT(e.episodio_id) n FROM {I} i LEFT JOIN {E} e
 ON i.cliente_id=e.cliente_id AND {nova} WHERE i.janela_30d_completa=1 GROUP BY i.episodio_id)
 SELECT COUNT(*) FROM {B} b JOIN ag a ON b.episodio_id=a.episodio_id WHERE b.confirmacoes_distintas_30d<>a.n''')
teste('dimensionamento_linhas',f'SELECT COUNT(*) FROM {D}',len(linhas))
teste('dimensionamento_consistente',f'''SELECT COUNT(*) FROM {D} WHERE n_teorico_total<>2*n_teorico_por_grupo OR n_disponivel_por_grupo<>519
 OR efeito_alvo<=0 OR n_teorico_por_grupo<2 OR conclusao_planejamento NOT IN ('NAO_CONCLUSIVA_EVENTOS_RAROS','APROXIMACAO_PRELIMINAR')
 OR (conclusao_planejamento='NAO_CONCLUSIVA_EVENTOS_RAROS' AND amostra_suficiente_aprox IS NOT NULL)
 OR (conclusao_planejamento='APROXIMACAO_PRELIMINAR' AND (amostra_suficiente_aprox IS NULL OR
 amostra_suficiente_aprox<>CASE WHEN n_disponivel_por_grupo>=n_teorico_por_grupo THEN 1 ELSE 0 END))''')
teste('regra_eventos_raros',f'''SELECT COUNT(*) FROM {D} WHERE conclusao_planejamento<>CASE
 WHEN metrica='CONTRIBUICAO_LIQUIDA_30D' AND eventos_esperados_por_grupo<20 THEN 'NAO_CONCLUSIVA_EVENTOS_RAROS'
 WHEN metrica<>'CONTRIBUICAO_LIQUIDA_30D' AND eventos_esperados_por_grupo<10 THEN 'NAO_CONCLUSIVA_EVENTOS_RAROS'
 ELSE 'APROXIMACAO_PRELIMINAR' END''')
teste('meta_financeira',f"SELECT COUNT(*) FROM {D} WHERE metrica='CONTRIBUICAO_LIQUIDA_30D' AND efeito_alvo={META_LIQUIDA_BRL}",1)
# Vazamento temporal: nenhuma variável de desfecho na atribuição/nenhum grupo na referência.
proibidos={'aprovou_7d','confirmou_7d','aprovou_30d','confirmou_30d','recorrente_30d','contribuicao_30d_centavos','receita_30d_centavos','perda_30d_centavos','confirmacao_em','aprovacao_em'}
assert not proibidos.intersection(spark.table(A).columns)
assert 'grupo' not in spark.table(B).columns and 'chave_sorteio' not in spark.table(B).columns
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks), [x for x in checks if x[-1]!='APROVADO']
print(f'RECONCILIACOES EXPERIMENTO: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

views={'atribuicao_piloto_crm':'pg_exp_atribuicao','equilibrio_piloto_crm':'pg_exp_equilibrio',
 'referencia_historica_piloto_crm':'pg_exp_referencia','dimensionamento_piloto_crm':'pg_exp_dimensionamento'}
for nome,v in views.items():
    dest=f'{G}.{nome}_{U}'
    spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {v}')
    for x,y in [(dest,v),(v,dest)]:
        assert scalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0,dest
    print(dest,scalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_elegibilidade_id',pf.lit(e.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_experimento_{U}')
spark.createDataFrame([(RUN,e.execucao_id,len(checks),len(views),nt,nc,SEMENTE,PROTOCOLO,CUSTO_ORIENTACAO_CENTAVOS,'APROVADO')],
 'execucao_id STRING, execucao_elegibilidade_id STRING, testes LONG, tabelas LONG, tratamento LONG, controle LONG, semente STRING, protocolo STRING, custo_orientacao_centavos LONG, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO'")==1
display(spark.sql(f'''SELECT estrato,clientes,tratamento,controle,ROUND(100*fracao_tratamento,2) tratamento_pct,
 ROUND(valor_medio_tratamento_brl,2) valor_medio_tratamento_brl,ROUND(valor_medio_controle_brl,2) valor_medio_controle_brl
 FROM {G}.equilibrio_piloto_crm_{U} ORDER BY estrato'''))
display(spark.sql(f'''SELECT COUNT(*) clientes,SUM(aprovou_7d) aprovacoes_7d,SUM(confirmou_7d) confirmacoes_7d,
 ROUND(100.0*SUM(confirmou_7d)/COUNT(*),2) confirmacao_pct,SUM(recorrente_30d) recorrentes_30d,
 ROUND(100.0*SUM(recorrente_30d)/COUNT(*),2) recorrencia_pct,SUM(contribuicao_30d_centavos)/100.0 contribuicao_historica_brl,
 ROUND(SUM(contribuicao_30d_centavos)/100.0/COUNT(*),4) contribuicao_media_brl
 FROM {G}.referencia_historica_piloto_crm_{U}'''))
display(spark.sql(f'''SELECT metrica,unidade,ROUND(referencia_historica,4) referencia_historica,
 ROUND(mde_teorico,4) mde_teorico,efeito_alvo,n_teorico_por_grupo,n_teorico_total,n_disponivel_por_grupo,amostra_suficiente_aprox,
 ROUND(eventos_esperados_por_grupo,2) eventos_esperados_por_grupo,conclusao_planejamento
 FROM {G}.dimensionamento_piloto_crm_{U} ORDER BY metrica,efeito_alvo'''))
print('Atribuicao retrospectiva em dados sinteticos, sem campanha. Referencia conjunta para planejamento, nao efeito. Poder/MDE teoricos; quando eventos sao raros, suficiencia fica nula. Baixa frequencia, assimetria e variancia exigem simulacao de poder e validacao prospectiva.')
print(f'EXPERIMENTO CRM: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)} | Tratamento: {nt} | Controle: {nc}')