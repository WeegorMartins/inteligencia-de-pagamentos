# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from hashlib import sha256
from io import BytesIO
from math import ceil
import json, platform
import numpy as np
import pandas as pd
import sklearn, joblib
from sklearn.metrics import average_precision_score, roc_auc_score, brier_score_loss
from threadpoolctl import threadpool_limits
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
B=f'{G}.base_modelo_recorrencia_{U}'; P=f'{G}.previsoes_modelo_recorrencia_{U}'
REG=f'{C}.registro_modelo_recorrencia_{U}'; M=f'{C}.manifesto_governanca_recorrencia_{U}'
RUN=str(uuid4()); VERSAO='GOVERNANCA_RECORRENCIA_V1'; SEED=20261126; REP_PERM=10; N_BOOT=500
ALVO='sem_nova_compra_30d'
VARIAVEIS=['episodios_30d','episodios_90d','aprovados_inicio_30d','recusados_inicio_30d',
 'decisoes_definidas_30d','recusas_investigaveis_30d','online_30d','confirmacoes_30d',
 'confirmacoes_60d','confirmacoes_90d','recencia_confirmacao_segundos',
 'valor_solicitado_confirmacoes_30d_centavos','valor_solicitado_recusas_30d_centavos']
REC=['recencia_confirmacao_segundos']; CHAVES=['data_ref','cliente_id','amostra']; CAMPOS=CHAVES+VARIAVEIS+[ALVO]
# Famílias particionam o contrato de variáveis. Permutação conjunta mantém dependências dentro da família,
# mas pode criar combinações artificiais ENTRE famílias. Não interpretar como causa, elasticidade ou efeito de intervenção.
GRUPOS={
 'INICIOS_FRICCOES_CANAL':['episodios_30d','episodios_90d','aprovados_inicio_30d','recusados_inicio_30d',
 'decisoes_definidas_30d','recusas_investigaveis_30d','online_30d','valor_solicitado_recusas_30d_centavos'],
 'CONFIRMACOES_RECENCIA_VALOR':['confirmacoes_30d','confirmacoes_60d','confirmacoes_90d',
 'recencia_confirmacao_segundos','valor_solicitado_confirmacoes_30d_centavos']}
# Limiares ilustrativos de monitoramento, não normativos; definidos após observar 07B, não validação prospectiva.
CAPACIDADES=[5,10,20]; PSI_ATENCAO=.10; PSI_ALERTA=.25; GAP_ATENCAO=.02; GAP_ALERTA=.03
GANHO_PRECISAO_MIN=.01
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1,n
    return rows[0]
s=manifesto('silver_episodios'); sim=manifesto('simulacao_crm'); base=manifesto('base_modelo_recorrencia'); mod=manifesto('modelagem_recorrencia')
assert s.status=='APROVADO_ESTRUTURAL' and sim.status=='APROVADO'
assert base.status=='APROVADO_ESTRUTURAL' and base.testes==32 and base.observacoes==33832 and base.variaveis==13
assert base.execucao_silver_id==s.execucao_id and base.execucao_simulacao_id==sim.execucao_id
assert mod.status=='APROVADO_ESTRUTURAL' and mod.versao=='MODELAGEM_RECORRENCIA_V1' and mod.execucao_base_id==base.execucao_id
assert mod.testes==56 and mod.tabelas==5 and mod.previsoes==15968 and mod.replicas==500
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_modelagem_recorrencia_{U} WHERE execucao_id='{mod.execucao_id}' AND status='APROVADO'")==56
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_modelagem_recorrencia_{U}')==56
regs=spark.table(REG).collect(); assert len(regs)==1
reg=regs[0]
assert reg.execucao_id==mod.execucao_id and reg.execucao_base_id==base.execucao_id and reg.modelo==mod.modelo and reg.decisao==mod.decisao
assert reg.versao==mod.versao and json.loads(reg.variaveis_json)==VARIAVEIS
artefato=bytes(reg.artefato); assert sha256(artefato).hexdigest()==reg.hash_artefato==mod.hash_artefato
# Joblib nunca deve carregar artefatos de terceiros. Este binário é o do próprio 07B e o hash é conferido antes.
amb=json.loads(reg.ambiente_json)
atual={'python':platform.python_version(),'sklearn':sklearn.__version__,'numpy':np.__version__,'pandas':pd.__version__,'joblib':joblib.__version__}
assert all(atual[k]==amb[k] for k in atual), f'Ambiente diferente do treino: {atual} vs {amb}. Nao desserializar.'
pacote=joblib.load(BytesIO(artefato))
assert pacote['versao']==reg.versao and pacote['modelo']==reg.modelo and pacote['variaveis']==VARIAVEIS and pacote['recencia']==REC
assert pacote['hash_treino']==reg.hash_treino and pacote['hash_validacao']==reg.hash_validacao
assert pacote['ambiente']==amb and pacote['protocolo']==json.loads(reg.protocolo_json)
modelo=reg.modelo
assert modelo in ['01_PREVALENCIA','02_RECENCIA','03_LOGISTICA','04_ARVORES_GRADIENTE']
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('MODELAGEM ANTERIOR: 56/56 TESTES CONFIRMADOS | Modelo:',modelo)

# COMMAND ----------

def carregar(amostra):
    return spark.sql(f"""SELECT DATE_FORMAT(data_ref,'yyyy-MM-dd') data_ref,cliente_id,amostra,
    {','.join(VARIAVEIS)},{ALVO} FROM {B} WHERE amostra='{amostra}'
    ORDER BY data_ref,cliente_id""").toPandas()
def hash_base(df):
    canonical=df[CAMPOS].copy()
    canonical[VARIAVEIS+[ALVO]]=canonical[VARIAVEIS+[ALVO]].astype('int64')
    canonical=canonical.sort_values(['data_ref','cliente_id'])
    return sha256(canonical.to_csv(index=False,lineterminator='\n').encode('utf-8')).hexdigest()
def y(df):return df[ALVO].to_numpy(dtype='int64')
def prever(df,referencia=False):
    if not referencia and modelo=='01_PREVALENCIA':return np.full(len(df),pacote['prevalencia_treino'],dtype='float64')
    rec=referencia or modelo=='02_RECENCIA'
    obj=pacote['referencia_recencia'] if rec else pacote['modelo_ajustado']
    with threadpool_limits(limits=2):
        return obj.predict_proba(df[REC if rec else VARIAVEIS].to_numpy(dtype='float64'))[:,1].astype('float64')
treino=carregar('TREINO'); val=carregar('VALIDACAO'); tes=carregar('TESTE')
for df,n,pos,h in [(treino,17864,2401,reg.hash_treino),(val,7818,1053,reg.hash_validacao),(tes,8150,711,reg.hash_teste)]:
    assert list(df.columns)==CAMPOS and len(df)==n and y(df).sum()==pos and hash_base(df)==h
    assert not df.duplicated(['cliente_id','data_ref']).any() and df[ALVO].isin([0,1]).all()
    assert np.isfinite(df[VARIAVEIS].to_numpy(float)).all() and (df[VARIAVEIS].to_numpy(float)>=0).all()
dados=pd.concat([val,tes],ignore_index=True).sort_values(['data_ref','cliente_id']).reset_index(drop=True)
grav=spark.sql(f"""SELECT data_ref,cliente_id,amostra,{ALVO},modelo,probabilidade_modelo,probabilidade_recencia,
 probabilidade_prevalencia,prioridade_modelo_10pct,prioridade_recencia_10pct,prioridade_prevalencia_10pct
 FROM {P} ORDER BY data_ref,cliente_id""").toPandas()
assert len(grav)==len(dados)==15968 and set(grav.modelo)=={modelo}
assert grav[CHAVES+[ALVO]].astype(str).equals(dados[CHAVES+[ALVO]].astype(str))
pm=prever(dados); pr=prever(dados,True); pp=np.full(len(dados),pacote['prevalencia_treino'])
assert np.allclose(pm,grav.probabilidade_modelo,atol=1e-12,rtol=0)
assert np.allclose(pr,grav.probabilidade_recencia,atol=1e-12,rtol=0)
assert np.allclose(pp,grav.probabilidade_prevalencia,atol=1e-12,rtol=0)
for nome in ['probabilidade_modelo','probabilidade_recencia','probabilidade_prevalencia',
             'prioridade_modelo_10pct','prioridade_recencia_10pct','prioridade_prevalencia_10pct']:
    dados[nome]=grav[nome].to_numpy()
print('Artefato restaurado; 15.968 previsoes reconciliadas sem novo ajuste.')

# COMMAND ----------

# Permuta linhas dentro do mesmo mês. Mantém o rótulo e o mês fixos.
# Permutação individual pode quebrar relações (por exemplo, aprovações <= episódios); famílias reduzem esse problema.
# Queda em AP positiva indica informação usada pelo modelo nesta amostra. Negativa pode ocorrer. Não é causalidade
# e não é prova de contribuição isolada; dados correlacionados compartilham informação. SD entre permutações NÃO é IC.
pv=prever(val); yv=y(val); ap_base=float(average_precision_score(yv,pv)); br_base=float(brier_score_loss(yv,pv))
indices_mes=[np.flatnonzero(val.data_ref.to_numpy()==d) for d in sorted(val.data_ref.unique())]
rng=np.random.default_rng(SEED+101)
# Mesmas permutações para comparar famílias/variáveis, sem selecionar conforme os resultados.
permutas=[]
for _ in range(REP_PERM):
    pos=np.arange(len(val))
    for idx in indices_mes:pos[idx]=rng.permutation(idx)
    permutas.append(pos)
lin_imp=[]
for tipo,nome,cols in [('INDIVIDUAL',x,[x]) for x in VARIAVEIS]+[('FAMILIA',n,cols) for n,cols in GRUPOS.items()]:
    deltas=[]; briers=[]
    for pos in permutas:
        alterada=val.copy()
        alterada[cols]=val.iloc[pos][cols].to_numpy()
        p=prever(alterada)
        deltas.append(ap_base-float(average_precision_score(yv,p)))
        briers.append(float(brier_score_loss(yv,p))-br_base)
    lin_imp.append((modelo,'VALIDACAO',tipo,nome,json.dumps(cols,ensure_ascii=False),len(cols),REP_PERM,ap_base,
      float(np.mean(deltas)),float(np.std(deltas,ddof=1)),float(np.min(deltas)),float(np.max(deltas)),float(np.mean(briers))))
print('Importancia calculada somente em validacao:',len(lin_imp),'grupos/variaveis.')

# COMMAND ----------

# PSI com faixas ancoradas no TREINO para variáveis e na VALIDAÇÃO para escores fora do treino.
# Não recalcular limites pelas amostras monitoradas. Faixa <= primeira borda, ... e > última.
# Para variáveis discretas com <=10 valores distintos, bordas nos valores observados; caso contrário quantis, sem duplicatas.
# Correção de 0,5 por faixa em ambas distribuições evita log(0); não é teste estatístico nem padrão regulatório.
def faixas_ref(x):
    x=np.asarray(x,dtype=float); u=np.unique(x)
    return u if len(u)<=10 else np.unique(np.quantile(x,np.linspace(0,1,11)))
def distribuicao(x,edges):
    return np.bincount(np.searchsorted(edges,np.asarray(x,float),side='left'),minlength=len(edges)+1)
def psi_contagens(a,b):
    u=(a+.5)/(a.sum()+.5*len(a)); v=(b+.5)/(b.sum()+.5*len(b))
    return float(np.sum((v-u)*np.log(v/u)))
def status_psi(psi):return 'ALERTA' if psi>=PSI_ALERTA else 'ATENCAO' if psi>=PSI_ATENCAO else 'ESTAVEL'
def gap_status(g):return 'ALERTA' if abs(g)>=GAP_ALERTA else 'ATENCAO' if abs(g)>=GAP_ATENCAO else 'ESTAVEL'
def ece(label,p):
    bins=np.minimum((p*10).astype(int),9)
    return float(sum(np.mean(z)*abs(label[z].mean()-p[z].mean()) for b in np.unique(bins) for z in [bins==b]))
spec_ref={x:('TREINO',treino[x].to_numpy(float)) for x in VARIAVEIS}
spec_ref['probabilidade_modelo']=('VALIDACAO_FORA_TREINO',pv)
refs={x:(orig,faixas_ref(v),v) for x,(orig,v) in spec_ref.items()}
lin_psi=[]; lin_des=[]
for data,g in dados.groupby('data_ref',sort=True):
    amostra=str(g.amostra.iloc[0]); label=y(g); p=g.probabilidade_modelo.to_numpy(float); r=g.probabilidade_recencia.to_numpy(float)
    for x,(orig,edges,ref) in refs.items():
        # Escore de validação é o próprio período de referência: só monitorar escore nos meses de teste.
        if x=='probabilidade_modelo' and amostra=='VALIDACAO':continue
        a=distribuicao(ref,edges); b=distribuicao(g[x].to_numpy(float),edges); psi=psi_contagens(a,b)
        lin_psi.append((str(data),amostra,x,orig,int(len(ref)),len(g),len(a),
            json.dumps(edges.tolist()),json.dumps(a.tolist()),json.dumps(b.tolist()),psi,status_psi(psi)))
    ap=float(average_precision_score(label,p)); ar=float(average_precision_score(label,r))
    bp=float(brier_score_loss(label,p)); br=float(brier_score_loss(label,r)); gap=float(p.mean()-label.mean())
    lin_des.append((str(data),amostra,modelo,len(g),int(label.sum()),float(label.mean()),float(p.mean()),gap,ece(label,p),
       ap,ar,ap-ar,float(roc_auc_score(label,p)),bp,br,br-bp,gap_status(gap),
       'REVISAR' if ap-ar<.01 or bp>br else 'SINAL_RELATIVO'))
print('Monitoramento:',len(lin_psi),'comparacoes de distribuicao;',len(lin_des),'meses.')

# COMMAND ----------

# Não usar resultados de teste para redefinir política, limiar, capacidade ou modelo.
def top(df,prob,percent):
    tmp=pd.DataFrame({'data':df.data_ref.to_numpy(),'id':df.cliente_id.to_numpy(),'p':np.asarray(prob),
     'tie':[sha256(f'{SEED}|{c}|{d}'.encode()).hexdigest() for c,d in zip(df.cliente_id,df.data_ref)]})
    mask=np.zeros(len(df),dtype=bool)
    for _,g in tmp.groupby('data',sort=True):
        idx=g.sort_values(['p','tie','id'],ascending=[False,True,True]).index[:ceil(percent/100*len(g))]
        mask[idx]=True
    return mask
lin_cap=[]
def calcular_cap(g,nivel,data,percent):
    label=y(g); m=top(g,g.probabilidade_modelo,percent); r=top(g,g.probabilidade_recencia,percent)
    n=int(m.sum()); nr=int(r.sum()); assert n==nr
    mm=int(label[m].sum()); rr=int(label[r].sum()); comum=int((m&r).sum())
    sm=int(label[m&~r].sum()); sr=int(label[r&~m].sum()); ambos=int(label[m&r].sum())
    total=int(label.sum())
    return (str(g.amostra.iloc[0]),nivel,data,percent,len(g),total,n,comum,n-comum,mm,rr,ambos,sm,sr,mm-rr,
      mm/n,rr/n,mm/n-rr/n,mm/total,rr/total,(mm/n)/(total/len(g)),(rr/n)/(total/len(g)))
for amostra,g in dados.groupby('amostra',sort=True):
    for pct in CAPACIDADES:lin_cap.append(calcular_cap(g,'AMOSTRA','TODAS',pct))
    for data,mes in g.groupby('data_ref',sort=True):
        for pct in CAPACIDADES:lin_cap.append(calcular_cap(mes,'MENSAL',str(data),pct))
# 10% é o mesmo critério do 07B; usar as flags persistidas no bootstrap emparelhado.
mt=top(dados,dados.probabilidade_modelo,10); rt=top(dados,dados.probabilidade_recencia,10)
assert np.array_equal(mt.astype(int),dados.prioridade_modelo_10pct.to_numpy(int))
assert np.array_equal(rt.astype(int),dados.prioridade_recencia_10pct.to_numpy(int))
dt=dados[dados.amostra=='TESTE'].reset_index(drop=True); label=y(dt)
m=dt.prioridade_modelo_10pct.to_numpy(bool); r=dt.prioridade_recencia_10pct.to_numpy(bool)
clientes,ix=np.unique(dt.cliente_id.to_numpy(),return_inverse=True); nc=len(clientes)
# Bootstrap de CLIENTES e das listas fixas. NÃO refazer rankings em cada amostra: mede apenas
# incerteza condicional ao modelo, dois meses e listas observadas, não uma futura política de contato.
def deltas_cap(w):
    return (1000*float(np.sum(w*label*(m.astype(int)-r.astype(int)))/w.sum()),
     100*float(np.sum(w*label*m)/np.sum(w*m)-np.sum(w*label*r)/np.sum(w*r)))
rng=np.random.default_rng(SEED+202); bs=[]
for _ in range(N_BOOT):
    w=np.bincount(rng.integers(0,nc,size=nc),minlength=nc)[ix]
    if w[m].sum()>0 and w[r].sum()>0: bs.append(deltas_cap(w))
arr=np.array(bs); assert len(arr)==N_BOOT
ponto=deltas_cap(np.ones(len(dt),int)); lin_ic=[]
for j,nome in enumerate(['DELTA_POSITIVOS_POR_1000_OBSERVACOES','DELTA_PRECISAO_PP']):
    lo,hi=np.quantile(arr[:,j],[.025,.975])
    lin_ic.append((modelo,'TESTE',10,nome,float(ponto[j]),float(lo),float(hi),int(nc),len(arr)))
# Segmentos mutuamente exclusivos, definidos por fricção ANTERIOR; não são elegibilidade CRM.
lin_seg=[]
def segmento(df):
    return np.where(df.recusados_inicio_30d.to_numpy()==0,'SEM_RECUSA_30D',
      np.where(df.recusas_investigaveis_30d.to_numpy()>0,'RECUSA_INVESTIGAVEL_30D','RECUSA_NAO_INVESTIGAVEL_30D'))
dados['segmento_friccao']=segmento(dados)
for (parte,seg),g in dados.groupby(['amostra','segmento_friccao'],sort=True):
    label=y(g); p=g.probabilidade_modelo.to_numpy(float); rm=g.probabilidade_recencia.to_numpy(float)
    pmask=g.prioridade_modelo_10pct.to_numpy(bool); rmask=g.prioridade_recencia_10pct.to_numpy(bool)
    pos=int(label.sum()); n=len(g)
    ap=float(average_precision_score(label,p)) if 0<pos<n else None
    ar=float(average_precision_score(label,rm)) if 0<pos<n else None
    lin_seg.append((parte,seg,n,pos,pos/n,float(p.mean()),ap,ar,float(brier_score_loss(label,p)),float(brier_score_loss(label,rm)),
     int(pmask.sum()),int(rmask.sum()),int(label[pmask].sum()),int(label[rmask].sum())))
linha10=next(t for t in lin_cap if t[0]=='TESTE' and t[1]=='AMOSTRA' and t[3]==10)
alertas_gap=sum(t[-2]=='ALERTA' for t in lin_des if t[1]=='TESTE')
# Julgamento retrospectivo transparente, NÃO critério pré-registrado antes do 07B.
# Mesmo se ganho de ranking fosse maior, não liberar: dados sintéticos, sem intervenção e sem economia real.
ganho_material=(linha10[17]>=GANHO_PRECISAO_MIN and lin_ic[1][5]>0)
recomendacao='AVALIAR_COMPLEXIDADE_EM_NOVA_AMOSTRA' if ganho_material else 'PREFERIR_RECENCIA_COMO_REFERENCIA_DE_PRIORIZACAO'
liberacao='BLOQUEADO_SEM_VALIDACAO_REAL'
print('Decisao:',recomendacao,'| Calibracao alerta meses teste:',alertas_gap,'|',liberacao)

# COMMAND ----------

schemas={
 'interpretabilidade_modelo_recorrencia':('modelo STRING, amostra STRING, tipo STRING, variavel_ou_familia STRING, variaveis_json STRING, n_variaveis LONG, repeticoes LONG, ap_base DOUBLE, queda_ap_media DOUBLE, desvio_permutacoes DOUBLE, queda_ap_min DOUBLE, queda_ap_max DOUBLE, piora_brier_media DOUBLE',lin_imp),
 'monitoramento_distribuicoes_recorrencia':('data_ref STRING, amostra STRING, variavel STRING, referencia STRING, n_referencia LONG, observacoes LONG, n_faixas LONG, bordas_json STRING, contagens_referencia_json STRING, contagens_mes_json STRING, psi DOUBLE, status_psi STRING',lin_psi),
 'monitoramento_desempenho_recorrencia':('data_ref STRING, amostra STRING, modelo STRING, observacoes LONG, positivos LONG, prevalencia DOUBLE, probabilidade_media DOUBLE, gap_calibracao DOUBLE, ece_10_faixas DOUBLE, ap_modelo DOUBLE, ap_recencia DOUBLE, delta_ap DOUBLE, auc_roc DOUBLE, brier_modelo DOUBLE, brier_recencia DOUBLE, melhoria_brier DOUBLE, status_calibracao STRING, status_relativo STRING',lin_des),
 'comparacao_capacidade_recorrencia':('amostra STRING, nivel STRING, data_ref STRING, capacidade_pct LONG, observacoes LONG, positivos LONG, selecionados LONG, sobreposicao LONG, exclusivos_por_lista LONG, positivos_modelo LONG, positivos_recencia LONG, positivos_comuns LONG, positivos_exclusivos_modelo LONG, positivos_exclusivos_recencia LONG, delta_positivos LONG, precisao_modelo DOUBLE, precisao_recencia DOUBLE, delta_precisao DOUBLE, cobertura_modelo DOUBLE, cobertura_recencia DOUBLE, lift_modelo DOUBLE, lift_recencia DOUBLE',lin_cap),
 'incerteza_capacidade_recorrencia':('modelo STRING, amostra STRING, capacidade_pct LONG, metrica STRING, estimativa DOUBLE, ic95_inf DOUBLE, ic95_sup DOUBLE, clientes_distintos LONG, replicas LONG',lin_ic),
 'diagnostico_friccao_modelo_recorrencia':('amostra STRING, segmento_friccao STRING, observacoes LONG, positivos LONG, prevalencia DOUBLE, probabilidade_media DOUBLE, ap_modelo DOUBLE, ap_recencia DOUBLE, brier_modelo DOUBLE, brier_recencia DOUBLE, selecionados_modelo_10pct LONG, selecionados_recencia_10pct LONG, positivos_modelo_10pct LONG, positivos_recencia_10pct LONG',lin_seg)}
def tabela(n):return f'{G}.{n}_{U}'
for nome,(schema,linhas) in schemas.items():
    spark.createDataFrame(linhas,schema).withColumn('execucao_id',pf.lit(RUN)).write.format('delta').mode('overwrite').saveAsTable(tabela(nome))
DEC=f'{C}.decisao_governanca_recorrencia_{U}'
spark.createDataFrame([(RUN,mod.execucao_id,base.execucao_id,reg.hash_artefato,VERSAO,modelo,recomendacao,liberacao,
 alertas_gap,linha10[14],linha10[17],lin_ic[1][5],lin_ic[1][6],
 'DADOS_SINTETICOS_SEM_EFEITO_CAUSAL; SEM_CONTATO; SEM_DECISAO_DE_CREDITO; SEM_AUTOMACAO')],
 'execucao_id STRING, execucao_modelagem_id STRING, execucao_base_id STRING, hash_artefato STRING, versao STRING, modelo STRING, recomendacao STRING, liberacao STRING, meses_alerta_calibracao LONG, delta_positivos_10pct LONG, delta_precisao_10pct DOUBLE, ic95_inf_delta_precisao_pp DOUBLE, ic95_sup_delta_precisao_pp DOUBLE, restricoes STRING'
 ).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(DEC)

# COMMAND ----------

checks=[]
def check(nome,ok):checks.append((RUN,nome,1 if bool(ok) else 0,1,'APROVADO' if bool(ok) else 'REPROVADO'))
check('artefato_hash',sha256(artefato).hexdigest()==reg.hash_artefato==mod.hash_artefato)
check('cadeia_execucao',reg.execucao_id==mod.execucao_id and reg.execucao_base_id==base.execucao_id)
check('ambiente_identico',atual==amb)
check('hashes_tres_amostras',hash_base(treino)==reg.hash_treino and hash_base(val)==reg.hash_validacao and hash_base(tes)==reg.hash_teste)
check('reproducao_chaves_rotulos',grav[CHAVES+[ALVO]].astype(str).equals(dados[CHAVES+[ALVO]].astype(str)))
check('reproducao_escore_modelo',np.allclose(pm,grav.probabilidade_modelo,rtol=0,atol=1e-12))
check('reproducao_escore_recencia',np.allclose(pr,grav.probabilidade_recencia,rtol=0,atol=1e-12))
check('reproducao_escore_prevalencia',np.allclose(pp,grav.probabilidade_prevalencia,rtol=0,atol=1e-12))
check('familias_particao',sorted(x for g in GRUPOS.values() for x in g)==sorted(VARIAVEIS))
check('permutas_bijecoes_mes',all(all(np.array_equal(np.sort(pos[idx]),idx) for idx in indices_mes) for pos in permutas))
check('interpretabilidade_quantidade',len(lin_imp)==15 and sum(t[2]=='INDIVIDUAL' for t in lin_imp)==13 and sum(t[2]=='FAMILIA' for t in lin_imp)==2)
check('interpretabilidade_so_validacao',all(t[1]=='VALIDACAO' and t[6]==REP_PERM for t in lin_imp))
check('importancia_finita',all(np.isfinite(t[7:]).all() and t[10]<=t[8]+1e-12<=t[11]+1e-12 and t[9]>=0 for t in lin_imp))
check('psi_quantidade',len(lin_psi)==54) # 13 variáveis × 4 meses + escore × 2 meses
check('psi_referencias',all((t[2]=='probabilidade_modelo' and t[1]=='TESTE' and t[3]=='VALIDACAO_FORA_TREINO' and t[4]==7818) or
 (t[2] in VARIAVEIS and t[3]=='TREINO' and t[4]==17864) for t in lin_psi))
check('psi_faixas_e_contagens',all(len(json.loads(t[7]))+1==t[6]==len(json.loads(t[8]))==len(json.loads(t[9]))
 and sum(json.loads(t[8]))==t[4] and sum(json.loads(t[9]))==t[5] for t in lin_psi))
check('psi_bordas_ordenadas',all(np.all(np.diff(json.loads(t[7]))>0) for t in lin_psi))
check('psi_formula_e_status',all(np.isfinite(t[10]) and t[10]>=-1e-12 and abs(t[10]-psi_contagens(np.array(json.loads(t[8])),np.array(json.loads(t[9]))))<1e-12 and t[11]==status_psi(t[10]) for t in lin_psi))
check('psi_identico_zero',all(abs(psi_contagens(distribuicao(v,e),distribuicao(v,e)))<1e-12 for _,e,v in refs.values()))
check('monitoramento_meses',len(lin_des)==4 and sum(t[3] for t in lin_des)==15968 and sum(t[4] for t in lin_des)==1764)
check('calibracao_gap_status',all(abs(t[7]-(t[6]-t[5]))<1e-12 and 0<=t[8]<=1 and t[16]==gap_status(t[7]) for t in lin_des))
check('desempenho_deltas',all(abs(t[11]-(t[9]-t[10]))<1e-12 and abs(t[15]-(t[14]-t[13]))<1e-12 for t in lin_des))
check('capacidade_quantidade',len(lin_cap)==18)
check('capacidade_congelada_modelo',np.array_equal(mt.astype(int),dados.prioridade_modelo_10pct.to_numpy(int)))
check('capacidade_congelada_recencia',np.array_equal(rt.astype(int),dados.prioridade_recencia_10pct.to_numpy(int)))
check('capacidade_reconciliacao',all(t[7]+t[8]==t[6] and t[11]+t[12]==t[9] and t[11]+t[13]==t[10] and t[9]-t[10]==t[14]==t[12]-t[13] for t in lin_cap))
check('capacidade_mensal',all(t[6]==ceil(t[3]/100*t[4]) for t in lin_cap if t[1]=='MENSAL'))
check('capacidade_amostra_soma_mes',all(all(t[k]==sum(m[k] for m in lin_cap if m[0]==t[0] and m[1]=='MENSAL' and m[3]==t[3]) for k in range(4,15)) for t in lin_cap if t[1]=='AMOSTRA'))
check('capacidade_metricas',all(abs(t[15]-t[9]/t[6])<1e-12 and abs(t[16]-t[10]/t[6])<1e-12 and abs(t[17]-(t[15]-t[16]))<1e-12 and abs(t[18]-t[9]/t[5])<1e-12 and abs(t[19]-t[10]/t[5])<1e-12 for t in lin_cap))
check('bootstrap_clientes_replicas',nc==4196 and len(arr)==N_BOOT and np.isfinite(arr).all())
check('bootstrap_estimativa',abs(lin_ic[0][4]-1000*linha10[14]/linha10[4])<1e-12 and abs(lin_ic[1][4]-100*linha10[17])<1e-12)
check('bootstrap_intervalos',all(t[5]<=t[6] and t[7]==nc and t[8]==N_BOOT for t in lin_ic))
check('segmentos_exclusivos',len(lin_seg)==6 and set(dados.segmento_friccao)=={'SEM_RECUSA_30D','RECUSA_INVESTIGAVEL_30D','RECUSA_NAO_INVESTIGAVEL_30D'})
check('segmentos_reconciliacao',all(all(sum(t[k] for t in lin_seg if t[0]==g[0])==g[j] for k,j in [(2,4),(3,5),(10,6),(11,6),(12,9),(13,10)]) for g in lin_cap if g[1]=='AMOSTRA' and g[3]==10))
check('sem_liberacao',liberacao=='BLOQUEADO_SEM_VALIDACAO_REAL')
# As tabelas são agregadas. Nenhuma lista de contatos, identificador de cliente ou coluna de elegibilidade.
check('esquemas_agregados',all(not {'cliente_id','contato','elegivel_crm'}&set(spark.table(tabela(n)).columns) for n in schemas))
# Reconciliar as 6 tabelas gravadas contra as listas originais com tolerância numérica.
chaves={
 'interpretabilidade_modelo_recorrencia':['tipo','variavel_ou_familia'],
 'monitoramento_distribuicoes_recorrencia':['data_ref','variavel'],
 'monitoramento_desempenho_recorrencia':['data_ref'],
 'comparacao_capacidade_recorrencia':['amostra','nivel','data_ref','capacidade_pct'],
 'incerteza_capacidade_recorrencia':['metrica'],
 'diagnostico_friccao_modelo_recorrencia':['amostra','segmento_friccao']}
for nome,(_,linhas) in schemas.items():
    df=spark.table(tabela(nome)).drop('execucao_id').toPandas()
    ref=pd.DataFrame(linhas,columns=df.columns); keys=chaves[nome]
    df=df.sort_values(keys).reset_index(drop=True); ref=ref.sort_values(keys).reset_index(drop=True)
    num=[k for k in df.columns if pd.api.types.is_numeric_dtype(df[k])]; outros=[k for k in df.columns if k not in num]
    check('persistencia_'+nome,len(df)==len(ref) and not df.duplicated(keys).any() and
     df[outros].astype(str).equals(ref[outros].astype(str)) and np.allclose(df[num].to_numpy(float),ref[num].to_numpy(float),rtol=0,atol=1e-12,equal_nan=True))
    check('execucao_'+nome,scalar(f"SELECT COUNT(*) FROM {tabela(nome)} WHERE execucao_id='{RUN}'")==len(linhas))
dec=spark.table(DEC).collect()
check('decisao_persistida',len(dec)==1 and dec[0].execucao_id==RUN and dec[0].execucao_modelagem_id==mod.execucao_id and
 dec[0].hash_artefato==reg.hash_artefato and dec[0].recomendacao==recomendacao and dec[0].liberacao==liberacao)
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(t[-1]=='APROVADO' for t in checks),[t for t in checks if t[-1]!='APROVADO']
audit.withColumn('execucao_modelagem_id',pf.lit(mod.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_governanca_recorrencia_{U}')
spark.createDataFrame([(RUN,mod.execucao_id,base.execucao_id,VERSAO,modelo,reg.hash_artefato,len(checks),len(schemas),REP_PERM,N_BOOT,recomendacao,liberacao,'APROVADO_ESTRUTURAL')],
 'execucao_id STRING, execucao_modelagem_id STRING, execucao_base_id STRING, versao STRING, modelo STRING, hash_artefato STRING, testes LONG, tabelas LONG, repeticoes_permutacao LONG, replicas LONG, recomendacao STRING, liberacao STRING, status STRING'
 ).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO_ESTRUTURAL'")==1
display(spark.sql(f"""SELECT tipo,variavel_ou_familia,n_variaveis,ROUND(ap_base,4) ap_base,
 ROUND(queda_ap_media,5) queda_ap_media,ROUND(desvio_permutacoes,5) desvio_permutacoes,ROUND(piora_brier_media,5) piora_brier_media
 FROM {tabela('interpretabilidade_modelo_recorrencia')} ORDER BY tipo,queda_ap_media DESC"""))
display(spark.sql(f"""SELECT data_ref,amostra,observacoes,ROUND(100*prevalencia,2) prevalencia_pct,
 ROUND(100*probabilidade_media,2) prob_media_pct,ROUND(100*gap_calibracao,2) gap_pp,ROUND(100*ece_10_faixas,2) ece_pp,
 ROUND(ap_modelo,4) ap_modelo,ROUND(ap_recencia,4) ap_recencia,ROUND(melhoria_brier,5) melhoria_brier,status_calibracao
 FROM {tabela('monitoramento_desempenho_recorrencia')} ORDER BY data_ref"""))
display(spark.sql(f"""SELECT data_ref,amostra,status_psi,COUNT(*) indicadores,ROUND(MAX(psi),4) max_psi
 FROM {tabela('monitoramento_distribuicoes_recorrencia')} GROUP BY data_ref,amostra,status_psi ORDER BY data_ref,status_psi"""))
display(spark.sql(f"""SELECT amostra,capacidade_pct,observacoes,selecionados,sobreposicao,positivos_modelo,positivos_recencia,delta_positivos,
 ROUND(100*precisao_modelo,2) precisao_modelo_pct,ROUND(100*precisao_recencia,2) precisao_recencia_pct,
 ROUND(100*delta_precisao,2) delta_precisao_pp
 FROM {tabela('comparacao_capacidade_recorrencia')} WHERE nivel='AMOSTRA' ORDER BY amostra,capacidade_pct"""))
display(spark.sql(f"""SELECT metrica,ROUND(estimativa,4) estimativa,ROUND(ic95_inf,4) ic95_inf,ROUND(ic95_sup,4) ic95_sup,
 clientes_distintos,replicas FROM {tabela('incerteza_capacidade_recorrencia')} ORDER BY metrica"""))
display(spark.sql(f"""SELECT amostra,segmento_friccao,observacoes,positivos,ROUND(100*prevalencia,2) prevalencia_pct,
 ROUND(100*probabilidade_media,2) prob_media_pct,ROUND(ap_modelo,4) ap_modelo,ROUND(ap_recencia,4) ap_recencia,
 selecionados_modelo_10pct,selecionados_recencia_10pct,positivos_modelo_10pct,positivos_recencia_10pct
 FROM {tabela('diagnostico_friccao_modelo_recorrencia')} ORDER BY amostra,segmento_friccao"""))
print('Interpretabilidade descritiva, PSI e limites ilustrativos, sem causalidade. Recencia e modelo NAO sao elegibilidade CRM ou autorizacao de credito. Nenhuma liberacao operacional.')
print(f'GOVERNANCA RECORRENCIA: APROVADO_ESTRUTURAL | Testes: {len(checks)} | Tabelas: {len(schemas)} | Recomendacao: {recomendacao} | {liberacao}')