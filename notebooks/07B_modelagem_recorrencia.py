# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from hashlib import sha256
from math import ceil
from io import BytesIO
import json, platform, sys
import numpy as np
import pandas as pd
import sklearn, joblib
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, StandardScaler
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, roc_auc_score, roc_curve, brier_score_loss, log_loss
from threadpoolctl import threadpool_limits
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
B=f'{G}.base_modelo_recorrencia_{U}'
M=f'{C}.manifesto_modelagem_recorrencia_{U}'
RUN=str(uuid4()); VERSAO='MODELAGEM_RECORRENCIA_V1'; SEED=20261126; N_BOOT=500
ALVO='sem_nova_compra_30d'
VARIAVEIS=['episodios_30d','episodios_90d','aprovados_inicio_30d','recusados_inicio_30d',
 'decisoes_definidas_30d','recusas_investigaveis_30d','online_30d','confirmacoes_30d',
 'confirmacoes_60d','confirmacoes_90d','recencia_confirmacao_segundos',
 'valor_solicitado_confirmacoes_30d_centavos','valor_solicitado_recusas_30d_centavos']
REC=['recencia_confirmacao_segundos']
P='01_PREVALENCIA'; R='02_RECENCIA'; L='03_LOGISTICA'; H='04_ARVORES_GRADIENTE'
MODELOS=[P,R,L,H]; COMPLEXOS=[L,H]
GANHO_AP=.01; FRACAO=.10
# Regras definidas ANTES de carregar o teste. AP = average precision (não PR-AUC trapezoidal).
PROTOCOLO={
 'alvo':ALVO,'treino':['2025-04','2025-08'],'validacao':['2025-09','2025-10'],'teste':['2025-11','2025-12'],
 'sementes':SEED,'margem_ap_absoluta':GANHO_AP,'capacidade_mensal':FRACAO,'replicas_cliente':N_BOOT,
 'selecao':'AP validacao >= AP recencia + 0.01 e Brier <= menor Brier entre prevalencia e recencia; maior AP, menor Brier, menor complexidade em empate. Fallback recencia apenas se AP > prevalencia e Brier <= prevalencia, senao prevalencia.',
 'criterio_teste':'Modelo complexo selecionado; AP >= AP recencia + 0.01; Brier <= ambos os baselines; limite inferior bootstrap delta AP >0; lift mensal agregado >1. Nao substituir modelo usando teste.',
 'uso':'Somente ensaio retrospectivo sintetico, planejamento; nenhuma acao automatica.'}
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    a=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(a)==1,n
    return a[0]
s=manifesto('silver_episodios'); sim=manifesto('simulacao_crm'); a=manifesto('base_modelo_recorrencia')
assert a.status=='APROVADO_ESTRUTURAL' and a.status_modelagem=='AMOSTRA_PARA_ENSAIO'
assert a.versao=='BASE_RECORRENCIA_V1' and a.testes==32 and a.tabelas==3 and a.observacoes==33832 and a.variaveis==13
assert a.execucao_silver_id==s.execucao_id and a.execucao_simulacao_id==sim.execucao_id
assert s.status=='APROVADO_ESTRUTURAL' and sim.status=='APROVADO'
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_base_modelo_recorrencia_{U} WHERE execucao_id='{a.execucao_id}' AND status='APROVADO'")==32
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_base_modelo_recorrencia_{U}')==32
assert scalar(f'SELECT COUNT(*) FROM {B}')==a.observacoes
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('BASE TEMPORAL: 32/32 testemunhos confirmados | scikit-learn:',sklearn.__version__)

# COMMAND ----------

CHAVES=['data_ref','cliente_id','amostra']; CAMPOS=CHAVES+VARIAVEIS+[ALVO]
def carregar(amostra):
    return spark.sql(f"""SELECT DATE_FORMAT(data_ref,'yyyy-MM-dd') data_ref,cliente_id,amostra,
    {','.join(VARIAVEIS)},{ALVO} FROM {B} WHERE amostra='{amostra}'
    ORDER BY data_ref,cliente_id""").toPandas()
def validar_base(df,amostra,n,pos,meses):
    assert list(df.columns)==CAMPOS, list(df.columns)
    assert len(df)==n and int(df[ALVO].sum())==pos and df[ALVO].isin([0,1]).all()
    assert set(df.amostra)=={amostra} and set(df.data_ref.str[:7])==set(meses)
    assert not df[CHAVES].isna().any().any() and not df.duplicated(['cliente_id','data_ref']).any()
    X=df[VARIAVEIS].to_numpy(dtype='float64')
    assert np.isfinite(X).all() and (X>=0).all()
    return df
treino=validar_base(carregar('TREINO'),'TREINO',17864,2401,[f'2025-{m:02d}' for m in range(4,9)])
validacao=validar_base(carregar('VALIDACAO'),'VALIDACAO',7818,1053,['2025-09','2025-10'])
# Hash dos dados usados pelo algoritmo, com ordem, nomes e inteiros canônicos.
def hash_base(df):
    canonical=df[CAMPOS].copy()
    canonical[VARIAVEIS+[ALVO]]=canonical[VARIAVEIS+[ALVO]].astype('int64')
    canonical=canonical.sort_values(['data_ref','cliente_id'])
    return sha256(canonical.to_csv(index=False,lineterminator='\n').encode('utf-8')).hexdigest()
hash_treino=hash_base(treino); hash_validacao=hash_base(validacao)
def y(df): return df[ALVO].to_numpy(dtype='int64')
def matriz(df,modelo): return df[REC if modelo==R else VARIAVEIS].to_numpy(dtype='float64')
prev_treino=float(y(treino).mean())
print('Treino:',len(treino),'| Validacao:',len(validacao),'| Prevalencia treino:',round(prev_treino,6))

# COMMAND ----------

def logistica():
    return Pipeline([('log1p',FunctionTransformer(np.log1p,validate=True)),
      ('padronizacao',StandardScaler()),('regressao',LogisticRegression(C=1.0,max_iter=1000,solver='lbfgs',random_state=SEED))])
ajustados={R:logistica(),L:logistica(),
 H:HistGradientBoostingClassifier(learning_rate=.05,max_iter=120,max_leaf_nodes=15,min_samples_leaf=100,
 l2_regularization=2.0,early_stopping=False,random_state=SEED)}
with threadpool_limits(limits=2):
    for nome,mod in ajustados.items():
        mod.fit(matriz(treino,nome),y(treino))
def prever(mod,df):
    if mod==P: return np.full(len(df),prev_treino,dtype='float64')
    with threadpool_limits(limits=2):
        return ajustados[mod].predict_proba(matriz(df,mod))[:,1].astype('float64')
def desempate(df):
    # Hash independente do rótulo, desempate estável, inclusive referência de prevalência.
    return np.array([sha256(f'{SEED}|{c}|{d}'.encode()).hexdigest() for c,d in zip(df.cliente_id,df.data_ref)])
def top10(df,prob):
    tmp=pd.DataFrame({'data':df.data_ref.to_numpy(),'id':df.cliente_id.to_numpy(),'p':prob,'tie':desempate(df)})
    selecionado=np.zeros(len(df),dtype=bool)
    for _,grupo in tmp.groupby('data',sort=True):
        idx=grupo.sort_values(['p','tie','id'],ascending=[False,True,True]).index[:ceil(FRACAO*len(grupo))]
        selecionado[idx]=True
    return selecionado
def metricas(df,prob):
    yt=y(df); prob=np.asarray(prob,dtype='float64')
    assert len(prob)==len(yt) and np.isfinite(prob).all() and ((prob>=0)&(prob<=1)).all()
    mask=top10(df,prob); n=int(mask.sum()); tp=int(yt[mask].sum()); preval=float(yt.mean())
    fpr,tpr,_=roc_curve(yt,prob)
    return {'observacoes':len(df),'positivos':int(yt.sum()),'prevalencia':preval,
      'probabilidade_media':float(prob.mean()),'ap':float(average_precision_score(yt,prob)),
      'auc_roc':float(roc_auc_score(yt,prob)),'ks':float(max(tpr-fpr)),
      'brier':float(brier_score_loss(yt,prob)),'log_loss':float(log_loss(yt,prob,labels=[0,1])),
      'selecionados_10pct':n,'positivos_10pct':tp,'precisao_10pct':tp/n,'cobertura_10pct':tp/int(yt.sum()),
      'lift_10pct':(tp/n)/preval}
probs_val={m:prever(m,validacao) for m in MODELOS}
val={m:metricas(validacao,probs_val[m]) for m in MODELOS}
def escolher(valid):
    candidatos=[m for m in COMPLEXOS if valid[m]['ap']>=valid[R]['ap']+GANHO_AP
     and valid[m]['brier']<=min(valid[R]['brier'],valid[P]['brier'])]
    if candidatos: return sorted(candidatos,key=lambda m:(-valid[m]['ap'],valid[m]['brier'],MODELOS.index(m)))[0]
    return R if valid[R]['ap']>valid[P]['ap'] and valid[R]['brier']<=valid[P]['brier'] else P
escolhido=escolher(val)
print('Modelo selecionado SOMENTE na validacao:',escolhido)
for m in MODELOS: print(m,'AP',round(val[m]['ap'],6),'Brier',round(val[m]['brier'],6))

# COMMAND ----------

ambiente={'python':platform.python_version(),'sklearn':sklearn.__version__,'numpy':np.__version__,
 'pandas':pd.__version__,'joblib':joblib.__version__}
pacote={'versao':VERSAO,'modelo':escolhido,'variaveis':VARIAVEIS.copy(),'recencia':REC.copy(),
 'prevalencia_treino':prev_treino,'modelo_ajustado':ajustados.get(escolhido),'referencia_recencia':ajustados[R],
 'ambiente':ambiente,'protocolo':PROTOCOLO,'hash_treino':hash_treino,'hash_validacao':hash_validacao}
buffer=BytesIO(); joblib.dump(pacote,buffer,compress=3); artefato=buffer.getvalue()
hash_artefato=sha256(artefato).hexdigest()
restaurado=joblib.load(BytesIO(artefato))
def prever_restaurado(mod,df):
    if mod==P:return np.full(len(df),restaurado['prevalencia_treino'],dtype='float64')
    obj=restaurado['referencia_recencia'] if mod==R else restaurado['modelo_ajustado']
    with threadpool_limits(limits=2):
        return obj.predict_proba(matriz(df,mod))[:,1].astype('float64')
assert np.allclose(prever_restaurado(escolhido,validacao),probs_val[escolhido],atol=1e-12,rtol=0)
assert np.allclose(prever_restaurado(R,validacao),probs_val[R],atol=1e-12,rtol=0)
congelado=escolhido
print('Artefato congelado antes de carregar o teste:',hash_artefato[:16], '| bytes:',len(artefato))

# COMMAND ----------

teste=validar_base(carregar('TESTE'),'TESTE',8150,711,['2025-11','2025-12'])
hash_teste=hash_base(teste)
modelos_teste=list(dict.fromkeys([P,R,congelado]))
probs_test={m:prever_restaurado(m,teste) for m in modelos_teste}
tes={m:metricas(teste,probs_test[m]) for m in modelos_teste}
# Incerteza emparelhada: reamostra CLIENTES com reposição, preservando todas as observações de cada cliente.
# Condicional a estes dois meses e ao modelo congelado; não é IC de generalização temporal nem causal.
def bootstrap_cliente(df,p_modelo,p_rec,n_reps):
    labels=y(df)
    clientes,idx=np.unique(df.cliente_id.to_numpy(),return_inverse=True)
    n=len(clientes); rng=np.random.default_rng(SEED)
    valores=[]
    for _ in range(n_reps):
        counts=np.bincount(rng.integers(0,n,size=n),minlength=n)
        w=counts[idx]
        if w[labels==1].sum()==0 or w[labels==0].sum()==0: continue
        apm=average_precision_score(labels,p_modelo,sample_weight=w)
        apr=average_precision_score(labels,p_rec,sample_weight=w)
        aucm=roc_auc_score(labels,p_modelo,sample_weight=w); aucr=roc_auc_score(labels,p_rec,sample_weight=w)
        bm=np.average((labels-p_modelo)**2,weights=w); br=np.average((labels-p_rec)**2,weights=w)
        valores.append((apm,apm-apr,aucm-aucr,br-bm))
    return n,np.array(valores,dtype='float64')
n_clientes,boot=bootstrap_cliente(teste,probs_test[congelado],probs_test[R],N_BOOT)
assert len(boot)==N_BOOT
deltas=[tes[congelado]['ap'],tes[congelado]['ap']-tes[R]['ap'],
 tes[congelado]['auc_roc']-tes[R]['auc_roc'],tes[R]['brier']-tes[congelado]['brier']]
nomes_ic=['AP_MODELO','DELTA_AP_VS_RECENCIA','DELTA_AUC_VS_RECENCIA','MELHORIA_BRIER_VS_RECENCIA']
ic=[]
for j,met in enumerate(nomes_ic):
    lo,hi=np.quantile(boot[:,j],[.025,.975])
    ic.append((congelado,met,float(deltas[j]),float(lo),float(hi),int(n_clientes),int(len(boot))))
sinal=(congelado in COMPLEXOS and tes[congelado]['ap']>=tes[R]['ap']+GANHO_AP
 and tes[congelado]['brier']<=min(tes[R]['brier'],tes[P]['brier']) and ic[1][3]>0
 and tes[congelado]['lift_10pct']>1)
decisao='PROTOTIPO_COM_SINAL' if sinal else 'SEM_EVIDENCIA_ADICIONAL'
print('Teste final congelado:',congelado,'|',decisao)

# COMMAND ----------

MET=['observacoes','positivos','prevalencia','probabilidade_media','ap','auc_roc','ks','brier','log_loss',
'selecionados_10pct','positivos_10pct','precisao_10pct','cobertura_10pct','lift_10pct']
SC_MET='observacoes LONG, positivos LONG, prevalencia DOUBLE, probabilidade_media DOUBLE, ap DOUBLE, auc_roc DOUBLE, ks DOUBLE, brier DOUBLE, log_loss DOUBLE, selecionados_10pct LONG, positivos_10pct LONG, precisao_10pct DOUBLE, cobertura_10pct DOUBLE, lift_10pct DOUBLE'
lin_av=[(parte,m,int(m==congelado),*(dados[m][k] for k in MET))
 for parte,dados in [('VALIDACAO',val),('TESTE',tes)] for m in dados]
lin_prev=[]; lin_mes=[]; lin_cal=[]
for parte,df,ps in [('VALIDACAO',validacao,probs_val),('TESTE',teste,probs_test)]:
    pm=ps[congelado]; pr=ps[R]; pp=ps[P]
    mt=top10(df,pm); rt=top10(df,pr); pt=top10(df,pp)
    for j,(data,c,label) in enumerate(zip(df.data_ref,df.cliente_id,y(df))):
        lin_prev.append((str(data),str(c),parte,congelado,int(label),float(pm[j]),float(pr[j]),float(pp[j]),int(mt[j]),int(rt[j]),int(pt[j])))
    # Métricas mensais dos baselines e modelo escolhido. A capacidade é recalculada por mês.
    for data in sorted(df.data_ref.unique()):
        idx=df.data_ref.to_numpy()==data
        for m in modelos_teste:
            t=metricas(df.loc[idx].reset_index(drop=True),ps[m][idx])
            lin_mes.append((str(data),parte,m,*(t[k] for k in MET)))
    # Faixas fixas de probabilidade 0–10%, ..., 90–100%; faixa vazia fica ausente.
    for m in modelos_teste:
        p=ps[m]; bins=np.minimum((p*10).astype('int64'),9)
        for b in sorted(np.unique(bins)):
            z=bins==b
            lin_cal.append((parte,m,int(b),float(b/10),float((b+1)/10),int(z.sum()),
               int(y(df)[z].sum()),float(p[z].mean()),float(y(df)[z].mean())))
schemas={
 'avaliacao_modelos_recorrencia':('amostra STRING, modelo STRING, selecionado INT, '+SC_MET,lin_av),
 'previsoes_modelo_recorrencia':('data_ref STRING, cliente_id STRING, amostra STRING, modelo STRING, sem_nova_compra_30d INT, probabilidade_modelo DOUBLE, probabilidade_recencia DOUBLE, probabilidade_prevalencia DOUBLE, prioridade_modelo_10pct INT, prioridade_recencia_10pct INT, prioridade_prevalencia_10pct INT',lin_prev),
 'avaliacao_temporal_modelo_recorrencia':('data_ref STRING, amostra STRING, modelo STRING, '+SC_MET,lin_mes),
 'calibracao_modelo_recorrencia':('amostra STRING, modelo STRING, faixa INT, inferior DOUBLE, superior DOUBLE, observacoes LONG, positivos LONG, probabilidade_media DOUBLE, taxa_observada DOUBLE',lin_cal),
 'incerteza_modelo_recorrencia':('modelo STRING, metrica STRING, estimativa DOUBLE, ic95_inf DOUBLE, ic95_sup DOUBLE, clientes_distintos LONG, replicas LONG',ic)}
# Salvar probabilidades DOUBLE sem arredondar; métricas para análise, não lista de contatos.
# Auditoria posterior usa propriedades e recomputação numérica tolerante, evitando igualdade exata de floats distribuídos.
DFs={n:spark.createDataFrame(linhas,schema) for n,(schema,linhas) in schemas.items()}
for n,df in DFs.items():
    df.withColumn('execucao_id',pf.lit(RUN)).write.format('delta').mode('overwrite').saveAsTable(f'{G}.{n}_{U}')
REG=f'{C}.registro_modelo_recorrencia_{U}'
spec=json.dumps(PROTOCOLO,ensure_ascii=False,sort_keys=True)
versoes=json.dumps(ambiente,sort_keys=True)
params=json.dumps({m:{k:str(v) for k,v in ajustados[m].get_params(deep=True).items() if '__' in k or m==H} for m in ajustados},sort_keys=True)
spark.createDataFrame([(RUN,a.execucao_id,VERSAO,congelado,hash_treino,hash_validacao,hash_teste,hash_artefato,
 spec,versoes,params,json.dumps(VARIAVEIS),bytearray(artefato),decisao)],
 'execucao_id STRING, execucao_base_id STRING, versao STRING, modelo STRING, hash_treino STRING, hash_validacao STRING, hash_teste STRING, hash_artefato STRING, protocolo_json STRING, ambiente_json STRING, parametros_json STRING, variaveis_json STRING, artefato BINARY, decisao STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(REG)

# COMMAND ----------

checks=[]
def check(nome,ok):
    checks.append((RUN,nome,1 if bool(ok) else 0,1,'APROVADO' if bool(ok) else 'REPROVADO'))
def tabela(n):return f'{G}.{n}_{U}'
AV=tabela('avaliacao_modelos_recorrencia'); PR=tabela('previsoes_modelo_recorrencia')
TM=tabela('avaliacao_temporal_modelo_recorrencia'); CAL=tabela('calibracao_modelo_recorrencia'); IC=tabela('incerteza_modelo_recorrencia')
check('treino_integridade',len(treino)==17864 and y(treino).sum()==2401)
check('validacao_integridade',len(validacao)==7818 and y(validacao).sum()==1053)
check('teste_integridade',len(teste)==8150 and y(teste).sum()==711)
check('chronologia_treino_validacao',pd.Timestamp(treino.data_ref.max())+pd.Timedelta(days=30)<=pd.Timestamp(validacao.data_ref.min()))
check('chronologia_validacao_teste',pd.Timestamp(validacao.data_ref.max())+pd.Timedelta(days=30)<=pd.Timestamp(teste.data_ref.min()))
check('variaveis_contrato',len(VARIAVEIS)==13 and len(set(VARIAVEIS))==13 and not set(VARIAVEIS)&set(CHAVES+[ALVO]))
check('hash_treino_estavel',hash_base(treino)==hash_treino)
check('hash_validacao_estavel',hash_base(validacao)==hash_validacao)
check('hash_teste_estavel',hash_base(teste)==hash_teste)
check('prevalencia_somente_treino',prev_treino==float(y(treino).mean()))
check('quatro_candidatos_validacao',set(val)==set(MODELOS))
check('somente_referencias_e_escolhido_teste',set(tes)=={P,R,congelado})
check('selecao_so_validacao',congelado==escolher(val)==escolhido)
check('modelo_referencia_dimensao',ajustados[R].n_features_in_==1)
check('modelo_logistica_dimensao',ajustados[L].n_features_in_==13)
check('modelo_arvores_dimensao',ajustados[H].n_features_in_==13)
check('logistica_convergiu',all(int(max(ajustados[m].named_steps['regressao'].n_iter_))<1000 for m in [R,L]))
check('classes_estimadores',all(list(x.classes_)==[0,1] for x in ajustados.values()))
check('transformacao_ajustada_treino',all(np.allclose(ajustados[m].named_steps['padronizacao'].mean_,np.log1p(matriz(treino,m)).mean(axis=0),rtol=1e-10,atol=1e-10) for m in [R,L]))
check('artefato_hash_e_escolha',sha256(artefato).hexdigest()==hash_artefato and restaurado['modelo']==congelado)
check('roundtrip_validacao',np.allclose(prever_restaurado(congelado,validacao),probs_val[congelado],atol=1e-12,rtol=0))
check('roundtrip_recencia',np.allclose(prever_restaurado(R,validacao),probs_val[R],atol=1e-12,rtol=0))
check('baseline_ap_prevalencia',abs(val[P]['ap']-val[P]['prevalencia'])<1e-12 and abs(tes[P]['ap']-tes[P]['prevalencia'])<1e-12)
check('baseline_auc_meio',val[P]['auc_roc']==.5 and tes[P]['auc_roc']==.5)
check('brier_baseline_formula',all(abs(d[P]['brier']-(d[P]['prevalencia']*(1-prev_treino)**2+(1-d[P]['prevalencia'])*prev_treino**2))<1e-12 for d in [val,tes]))
check('previsoes_quantidade',scalar(f'SELECT COUNT(*) FROM {PR}')==len(validacao)+len(teste))
check('previsoes_chave',scalar(f'SELECT COUNT(*) FROM (SELECT cliente_id,data_ref FROM {PR} GROUP BY cliente_id,data_ref HAVING COUNT(*)<>1) z')==0)
check('previsoes_sem_treino',scalar(f"SELECT COUNT(*) FROM {PR} WHERE amostra NOT IN ('VALIDACAO','TESTE')")==0)
check('previsoes_origem_e_rotulo',scalar(f'''SELECT COUNT(*) FROM {PR} p LEFT JOIN {B} b ON p.cliente_id=b.cliente_id
 AND p.data_ref=DATE_FORMAT(b.data_ref,'yyyy-MM-dd') WHERE b.cliente_id IS NULL OR p.amostra<>b.amostra OR p.{ALVO}<>b.{ALVO}''')==0)
check('previsoes_probabilidades',scalar(f'''SELECT COUNT(*) FROM {PR} WHERE
 { ' OR '.join(f'{v} IS NULL OR isnan({v}) OR {v}<0 OR {v}>1' for v in ['probabilidade_modelo','probabilidade_recencia','probabilidade_prevalencia']) }''')==0)
check('previsoes_flags_binarias',scalar(f'''SELECT COUNT(*) FROM {PR} WHERE
 {' OR '.join(f'{v} IS NULL OR {v} NOT IN (0,1)' for v in ['prioridade_modelo_10pct','prioridade_recencia_10pct','prioridade_prevalencia_10pct'])}''')==0)
check('capacidade_mensal_10pct',scalar(f'''SELECT COUNT(*) FROM (SELECT data_ref,COUNT(*) n,SUM(prioridade_modelo_10pct) a,
 SUM(prioridade_recencia_10pct) b,SUM(prioridade_prevalencia_10pct) c FROM {PR} GROUP BY data_ref) z
 WHERE a<>CEIL(n/10.0) OR b<>CEIL(n/10.0) OR c<>CEIL(n/10.0)''')==0)
check('baseline_probabilidade_persistida',scalar(f'SELECT COUNT(*) FROM {PR} WHERE ABS(probabilidade_prevalencia-{prev_treino})>1e-12')==0)
check('modelo_congelado_em_previsoes',scalar(f"SELECT COUNT(*) FROM {PR} WHERE modelo<>'{congelado}'")==0)
check('avaliacoes_quantidade',scalar(f'SELECT COUNT(*) FROM {AV}')==len(lin_av))
check('avaliacoes_mensais_quantidade',scalar(f'SELECT COUNT(*) FROM {TM}')==len(lin_mes))
check('calibracao_quantidade',scalar(f'SELECT COUNT(*) FROM {CAL}')==len(lin_cal))
check('calibracao_faixas',scalar(f'''SELECT COUNT(*) FROM {CAL} WHERE faixa<0 OR faixa>9 OR observacoes<=0
 OR positivos<0 OR positivos>observacoes OR probabilidade_media<inferior-1e-12 OR probabilidade_media>superior+1e-12
 OR ABS(taxa_observada-positivos*1.0/observacoes)>1e-12''')==0)
check('calibracao_reconciliada',scalar(f'''SELECT COUNT(*) FROM (SELECT amostra,modelo,SUM(observacoes) n,SUM(positivos) p
 FROM {CAL} GROUP BY amostra,modelo) z JOIN {AV} a ON z.amostra=a.amostra AND z.modelo=a.modelo
 WHERE z.n<>a.observacoes OR z.p<>a.positivos''')==0)
check('bootstrap_clientes',n_clientes==4196 and len(boot)==N_BOOT and np.isfinite(boot).all())
check('bootstrap_ic',all(r[3]<=r[4] for r in ic) and scalar(f'SELECT COUNT(*) FROM {IC}')==4)
check('metricas_finitas',all(np.isfinite([d[m][k] for k in MET]).all() for d in [val,tes] for m in d))
# Reconciliação dos escores individuais gravados, sem EXCEPT ALL de valores calculados em motores distintos.
grav=spark.sql(f'SELECT data_ref,cliente_id,amostra,{ALVO},probabilidade_modelo,probabilidade_recencia,probabilidade_prevalencia,prioridade_modelo_10pct,prioridade_recencia_10pct,prioridade_prevalencia_10pct FROM {PR} ORDER BY data_ref,cliente_id').toPandas()
esperado=pd.DataFrame([(r[0],r[1],r[2],r[4],*r[5:]) for r in lin_prev],columns=grav.columns).sort_values(['data_ref','cliente_id']).reset_index(drop=True)
check('persistencia_chaves_rotulos',grav.iloc[:,:4].astype(str).equals(esperado.iloc[:,:4].astype(str)))
check('persistencia_probabilidades',np.allclose(grav.iloc[:,4:7].to_numpy(float),esperado.iloc[:,4:7].to_numpy(float),rtol=0,atol=1e-12))
check('persistencia_prioridades',np.array_equal(grav.iloc[:,7:].to_numpy(int),esperado.iloc[:,7:].to_numpy(int)))
# Reconciliar métricas gravadas com métricas calculadas no driver; igualdade tolerante, chave única.
for nome,colunas,orig in [
 ('avaliacao_modelos_recorrencia',['amostra','modelo'],lin_av),
 ('avaliacao_temporal_modelo_recorrencia',['data_ref','amostra','modelo'],lin_mes),
 ('calibracao_modelo_recorrencia',['amostra','modelo','faixa'],lin_cal),
 ('incerteza_modelo_recorrencia',['modelo','metrica'],ic)]:
    df=spark.table(tabela(nome)).drop('execucao_id').toPandas()
    ref=pd.DataFrame(orig,columns=df.columns)
    df=df.sort_values(colunas).reset_index(drop=True); ref=ref.sort_values(colunas).reset_index(drop=True)
    nums=[k for k in df.columns if pd.api.types.is_numeric_dtype(df[k])]
    outros=[k for k in df.columns if k not in nums]
    check('persistencia_'+nome,len(df)==len(ref) and not df.duplicated(colunas).any()
      and df[outros].astype(str).equals(ref[outros].astype(str)) and np.allclose(df[nums].to_numpy(float),ref[nums].to_numpy(float),rtol=0,atol=1e-12))
reg=spark.table(REG).collect()
check('registro_artefato',len(reg)==1 and reg[0].execucao_id==RUN and reg[0].execucao_base_id==a.execucao_id
 and reg[0].modelo==congelado and sha256(bytes(reg[0].artefato)).hexdigest()==hash_artefato==reg[0].hash_artefato
 and reg[0].hash_treino==hash_treino and reg[0].hash_validacao==hash_validacao and reg[0].hash_teste==hash_teste)
check('nenhuma_liberacao_operacional',decisao in ['PROTOTIPO_COM_SINAL','SEM_EVIDENCIA_ADICIONAL'])
for n,(_,linhas) in schemas.items():
    check('execucao_'+n,scalar(f"SELECT COUNT(*) FROM {tabela(n)} WHERE execucao_id='{RUN}'")==len(linhas))
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(r[-1]=='APROVADO' for r in checks),[r for r in checks if r[-1]!='APROVADO']
audit.withColumn('execucao_base_id',pf.lit(a.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_modelagem_recorrencia_{U}')
spark.createDataFrame([(RUN,a.execucao_id,VERSAO,congelado,hash_artefato,len(checks),len(schemas),len(lin_prev),N_BOOT,decisao,'APROVADO_ESTRUTURAL')],
 'execucao_id STRING, execucao_base_id STRING, versao STRING, modelo STRING, hash_artefato STRING, testes LONG, tabelas LONG, previsoes LONG, replicas LONG, decisao STRING, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO_ESTRUTURAL'")==1
display(spark.sql(f'''SELECT amostra,modelo,selecionado,observacoes,positivos,
 ROUND(100*prevalencia,2) prevalencia_pct,ROUND(ap,4) ap,ROUND(auc_roc,4) auc_roc,
 ROUND(100*ks,2) ks_pct,ROUND(brier,5) brier,ROUND(100*probabilidade_media,2) prob_media_pct,
 selecionados_10pct,positivos_10pct,ROUND(100*precisao_10pct,2) precisao_pct,ROUND(100*cobertura_10pct,2) cobertura_pct,
 ROUND(lift_10pct,2) lift_10pct FROM {AV} ORDER BY CASE amostra WHEN 'VALIDACAO' THEN 1 ELSE 2 END,modelo'''))
display(spark.sql(f'''SELECT data_ref,amostra,modelo,observacoes,ROUND(100*prevalencia,2) prevalencia_pct,
 ROUND(100*probabilidade_media,2) prob_media_pct,ROUND(ap,4) ap,ROUND(brier,5) brier,
 ROUND(lift_10pct,2) lift_10pct FROM {TM} WHERE modelo='{congelado}' ORDER BY data_ref'''))
display(spark.sql(f'''SELECT metrica,ROUND(estimativa,5) estimativa,ROUND(ic95_inf,5) ic95_inf,
 ROUND(ic95_sup,5) ic95_sup,clientes_distintos,replicas FROM {IC} ORDER BY metrica'''))
print('Dados sinteticos. Probabilidade de ausencia de nova compra nao e churn, propensao a contato, elegibilidade CRM, resultado causal ou receita. Nenhuma liberacao operacional; IC agrupado por cliente e condicional aos dois meses finais.')
print(f'MODELAGEM RECORRENCIA: APROVADO_ESTRUTURAL | Testes: {len(checks)} | Tabelas: {len(schemas)} | Previsoes: {len(lin_prev)} | Modelo: {congelado} | {decisao}')