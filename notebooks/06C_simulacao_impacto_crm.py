# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from hashlib import sha256
from random import Random
from math import sqrt
from statistics import NormalDist
from collections import defaultdict
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
A=f'{G}.atribuicao_piloto_crm_{U}'; B=f'{G}.referencia_historica_piloto_crm_{U}'
EL=f'{G}.elegibilidade_crm_{U}'
RUN=str(uuid4()); M=f'{C}.manifesto_simulacao_crm_{U}'
PROTOCOLO='PILOTO_DESBLOQUEIO_V1'; VERSAO='SIMULACAO_IMPACTO_V1'
SEED='20261126_SIMULACAO_V1'; N_REPS=500; META_CENTAVOS=25
T='TRATAMENTO_SIMULADO'; C0='CONTROLE_SIMULADO'; Z=NormalDist().inv_cdf(.975)
# Probabilidades em pontos-base (100 bps = 1%). Resposta EXTRA condicional à ausência de aprovação do índice em 30d.
# Não são estimativas. Reversão e perda integral são mutuamente exclusivas, sintéticas e assumidas dentro de 30d.
# Custo de intervenção por atribuído, não por entrega. Placebo não tem custo nem resposta.
cenarios=[
 ('00_PLACEBO_HISTORICO',0,0,0,0),
 ('01_SEM_RESPOSTA',0,250,20,20),
 ('02_RESPOSTA_3PCT',300,250,20,20),
 ('03_RESPOSTA_10PCT',1000,250,20,20),
 ('04_RESPOSTA_25PCT',2500,250,20,20),
 ('05_RESPOSTA_25PCT_PERDA_ESTRESSE',2500,250,100,20)
]
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1, f'Manifesto {n} ausente ou duplicado.'
    return rows[0]
s=manifesto('silver_episodios'); d=manifesto('diagnostico'); f=manifesto('friccoes'); g=manifesto('segmentacao')
h=manifesto('coortes'); p=manifesto('priorizacao'); e=manifesto('elegibilidade'); ex=manifesto('experimento')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.execucao_silver_id==s.execucao_id
assert f.status=='APROVADO' and f.testes==47 and f.execucao_diagnostico_id==d.execucao_id
assert g.status=='APROVADO' and g.testes==64 and g.execucao_friccoes_id==f.execucao_id
assert h.status=='APROVADO' and h.testes==31 and h.execucao_segmentacao_id==g.execucao_id
assert p.status=='APROVADO' and p.testes==60 and p.execucao_coortes_id==h.execucao_id
assert e.status=='APROVADO' and e.testes==48 and e.execucao_priorizacao_id==p.execucao_id
assert ex.status=='APROVADO' and ex.testes==35 and ex.tabelas==4 and ex.execucao_elegibilidade_id==e.execucao_id
assert ex.tratamento==ex.controle==519 and ex.protocolo==PROTOCOLO and ex.custo_orientacao_centavos==20
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_experimento_{U} WHERE execucao_id='{ex.execucao_id}' AND status='APROVADO'")==35
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_experimento_{U}')==35
assert scalar(f'SELECT COUNT(*) FROM {A}')==1038 and scalar(f'SELECT COUNT(*) FROM {B}')==1038
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('DESENHO ANTERIOR: 35/35 TESTES CONFIRMADOS')

# COMMAND ----------

q=f'''SELECT a.cliente_id,a.episodio_id,a.estrato,a.grupo,a.valor_centavos,
 b.aprovou_7d,b.confirmou_7d,b.aprovou_30d,b.confirmou_30d,b.recorrente_30d,
 b.volume_liquido_30d_centavos,b.receita_30d_centavos,b.custo_30d_centavos,b.perda_30d_centavos,b.contribuicao_30d_centavos,b.eventos_financeiros_30d
 FROM {A} a JOIN {B} b ON a.episodio_id=b.episodio_id AND a.cliente_id=b.cliente_id ORDER BY a.cliente_id'''
base=[r.asDict() for r in spark.sql(q).collect()]
assert len(base)==1038 and len({r['cliente_id'] for r in base})==1038
def sorteio(id,tipo):
    # 10 mil valores equiprováveis aproximados; chave independente da atribuição 06B.
    return int(sha256(f'{SEED}|{tipo}|{id}'.encode()).hexdigest(),16)%10000
def parametros_fin(valor):
    # Mesmas hipóteses do gerador: receita 1,2%, custo 0,25% + R$0,08, centavos truncados.
    return valor*120//10000,valor*25//10000+8
def extra(r,p_resp,p_rev,p_perda,u,v):
    if r['aprovou_30d']!=0 or u>=p_resp:return (0,0,0,0,0,0,0)
    valor=r['valor_centavos']; receita,custo=parametros_fin(valor)
    rev=int(v<p_rev); perda=int(p_rev<=v<p_rev+p_perda)
    # Confirmação não deixa de existir por reversão futura. O volume/receita são líquidos.
    return (1,rev,perda,0 if rev else valor,0 if rev else receita,custo,valor if perda else 0)
chaves_fin=['volume_liquido_30d_centavos','receita_30d_centavos','custo_30d_centavos','perda_30d_centavos']
linhas=[]; modelos={}
for nome,pr,pv,pl,cc in cenarios:
    registros=[]
    for r in base:
        u=sorteio(r['cliente_id'],'RESPOSTA'); v=sorteio(r['cliente_id'],'FINANCEIRO')
        conv,rev,per,vol,rec,custo,perda=extra(r,pr,pv,pl,u,v)
        y0=r['contribuicao_30d_centavos']; y1=y0+rec-custo-perda-cc
        tratado=int(r['grupo']==T); real_conv=conv*tratado
        vol_obs=r[chaves_fin[0]]+tratado*vol; rec_obs=r[chaves_fin[1]]+tratado*rec
        custo_obs=r[chaves_fin[2]]+tratado*custo; perda_obs=r[chaves_fin[3]]+tratado*perda
        custo_int=tratado*cc; saldo_obs=rec_obs-custo_obs-perda_obs-custo_int
        # Y1 é potencial hipotético inclusive para controle; realizado apenas conforme atribuição.
        l=(nome,r['cliente_id'],r['episodio_id'],r['estrato'],r['grupo'],pr,pv,pl,cc,r['valor_centavos'],
           r['aprovou_30d'],r['confirmou_7d'],r['recorrente_30d'],y0,u,v,conv,rev,per,vol,rec,custo,perda,y1,
           real_conv,rev*tratado,per*tratado,r['aprovou_7d']+real_conv,r['confirmou_7d']+real_conv,
           r['recorrente_30d'],vol_obs,rec_obs,custo_obs,perda_obs,custo_int,saldo_obs)
        linhas.append(l); registros.append(l)
    modelos[nome]=registros
schema='''cenario STRING,cliente_id STRING,episodio_id STRING,estrato STRING,grupo STRING,
 resposta_bp LONG,reversao_bp LONG,perda_bp LONG,custo_premissa_centavos LONG,valor_centavos LONG,
 aprovou_30d_historico LONG,confirmou_7d_historico LONG,recorrente_30d_historico LONG,y0_contribuicao_centavos LONG,
 sorteio_resposta LONG,sorteio_financeiro LONG,confirmacao_extra_potencial LONG,reversao_extra_potencial LONG,perda_extra_potencial LONG,
 volume_extra_potencial_centavos LONG,receita_extra_potencial_centavos LONG,custo_extra_potencial_centavos LONG,perda_extra_potencial_centavos LONG,
 y1_contribuicao_centavos LONG,confirmacao_extra_atribuida LONG,reversao_extra_atribuida LONG,perda_extra_atribuida LONG,
 aprovou_7d_modelado LONG,confirmou_7d_modelado LONG,recorrente_30d_modelado LONG,volume_modelado_centavos LONG,receita_modelada_centavos LONG,
 custo_financeiro_modelado_centavos LONG,perda_modelada_centavos LONG,custo_intervencao_modelado_centavos LONG,contribuicao_liquida_modelada_centavos LONG'''
df=spark.createDataFrame(linhas,schema)
df.createOrReplaceTempView('pg_sim_desfechos')
cols=[x.strip().split()[0] for x in schema.split(',')]; pos={k:j for j,k in enumerate(cols)}

# COMMAND ----------

def media_var(xs):
    n=len(xs); sm=sum(xs); ss=sum(x*x for x in xs)
    m=sm/n; var=max(0,(ss-sm*sm/n)/(n-1)) if n>1 else 0.
    return m,var
def contraste(grupos):
    total=sum(len(t)+len(c) for t,c in grupos.values()); delta=0.; var=0.
    for t,c in grupos.values():
        assert len(t)>1 and len(c)>1
        w=(len(t)+len(c))/total; mt,vt=media_var(t); mc,vc=media_var(c)
        delta+=w*(mt-mc); var+=w*w*(vt/len(t)+vc/len(c))
    se=sqrt(var)
    return delta,delta-Z*se,delta+Z*se
def grupos_de(registros,campo):
    d=defaultdict(lambda:([],[]))
    for r in registros:d[r[pos['estrato']]][0 if r[pos['grupo']]==T else 1].append(r[pos[campo]])
    return d
def soma_arm(registros,campo,arm):
    return sum(r[pos[campo]] for r in registros if r[pos['grupo']]==arm)
def expectativa(pr,pv,pl,cc):
    # Valor esperado de Y1−Y0 sob as premissas, não resultado real.
    ganho=sum((parametros_fin(r['valor_centavos'])[0]*(1-pv/10000)
              -parametros_fin(r['valor_centavos'])[1]-r['valor_centavos']*pl/10000)
              for r in base if r['aprovou_30d']==0)/len(base)
    return (pr/10000*ganho-cc)*10,ganho
resumos=[]
for nome,pr,pv,pl,cc in cenarios:
    rr=modelos[nome]
    fin=grupos_de(rr,'contribuicao_liquida_modelada_centavos'); conf=grupos_de(rr,'confirmou_7d_modelado'); recorr=grupos_de(rr,'recorrente_30d_modelado')
    delta,lo,hi=contraste(fin); dc,clo,chi=contraste(conf); dr,rlo,rhi=contraste(recorr)
    nt=sum(len(t) for t,c in fin.values()); nc=sum(len(c) for t,c in fin.values())
    ct=soma_arm(rr,'contribuicao_liquida_modelada_centavos',T); c0=soma_arm(rr,'contribuicao_liquida_modelada_centavos',C0)
    convt=soma_arm(rr,'confirmou_7d_modelado',T); convc=soma_arm(rr,'confirmou_7d_modelado',C0)
    aten=1000/100 # centavos por índice -> BRL por mil (x10)
    esperado,ganho=expectativa(pr,pv,pl,cc)
    ate=sum(r[pos['y1_contribuicao_centavos']]-r[pos['y0_contribuicao_centavos']] for r in rr)/len(rr)*aten
    bke=cc/ganho*100 if ganho>0 and cc>0 else None
    meta=(cc+META_CENTAVOS)/ganho*100 if ganho>0 and cc>0 else None
    flag=int(nome!='00_PLACEBO_HISTORICO' and delta>META_CENTAVOS and lo>0)
    # Nunca liberar operação a partir de uma hipótese modelada; métricas operacionais indisponíveis.
    resumos.append((nome,pr,pv,pl,cc,nt,nc,convt,convc,soma_arm(rr,'confirmacao_extra_atribuida',T),
        soma_arm(rr,'perda_extra_atribuida',T),soma_arm(rr,'reversao_extra_atribuida',T),ct,c0,
        soma_arm(rr,'custo_intervencao_modelado_centavos',T),soma_arm(rr,'perda_modelada_centavos',T),soma_arm(rr,'perda_modelada_centavos',C0),
        delta*aten,lo*aten,hi*aten,(ct/nt-c0/nc)*aten,dc*100,clo*100,chi*100,dr*100,rlo*100,rhi*100,
        esperado,ate,bke,meta,flag,'NAO_LIBERAR_SEM_VALIDACAO_REAL','IC_NORMAL_ILUSTRATIVO_EVENTOS_RAROS'))
schema_res='''cenario STRING,resposta_bp LONG,reversao_bp LONG,perda_bp LONG,custo_premissa_centavos LONG,
 n_tratamento LONG,n_controle LONG,confirmados_t LONG,confirmados_c LONG,confirmacoes_extras_t LONG,perdas_extras_t LONG,reversoes_extras_t LONG,
 contribuicao_t_centavos LONG,contribuicao_c_centavos LONG,custo_intervencao_t_centavos LONG,perda_t_centavos LONG,perda_c_centavos LONG,
 incremento_1000_brl DOUBLE,ic95_inf_1000_brl DOUBLE,ic95_sup_1000_brl DOUBLE,incremento_nao_ajustado_1000_brl DOUBLE,
 delta_confirmacao_pp DOUBLE,ic95_inf_confirmacao_pp DOUBLE,ic95_sup_confirmacao_pp DOUBLE,
 delta_recorrencia_pp DOUBLE,ic95_inf_recorrencia_pp DOUBLE,ic95_sup_recorrencia_pp DOUBLE,
 incremento_esperado_modelo_1000_brl DOUBLE,incremento_potencial_realizado_1000_brl DOUBLE,
 resposta_equilibrio_pct DOUBLE,resposta_meta_pct DOUBLE,criterio_financeiro_simulado LONG,decisao_operacional STRING,limite_inferencia STRING'''
spark.createDataFrame(resumos,schema_res).createOrReplaceTempView('pg_sim_efeitos')

# COMMAND ----------

pop=defaultdict(list); tamanhos=defaultdict(lambda:[0,0])
for r in base:
    pop[r['estrato']].append((r['contribuicao_30d_centavos'],r['aprovou_30d'],r['valor_centavos']))
    tamanhos[r['estrato']][0 if r['grupo']==T else 1]+=1
def tratar_amostra(x,pr,pv,pl,cc,rng):
    y0,a,valor=x; y=y0-cc
    if a==0 and rng.randrange(10000)<pr:
        receita,custo=parametros_fin(valor); v=rng.randrange(10000)
        y+=(0 if v<pv else receita)-custo-(valor if pv<=v<pv+pl else 0)
    return y
mc=[]
for nome,pr,pv,pl,cc in cenarios[1:]: # placebo não tem intervenção nem custo
    for mult in (1,2):
        rs=Random(int(sha256(f'{SEED}|MC|{nome}|{mult}'.encode()).hexdigest(),16))
        efeitos=[]; ic_pos=0; atende=0
        for _ in range(N_REPS):
            gr={}
            for est in sorted(pop):
                n0,n1=tamanhos[est]; pool=pop[est]
                ts=rs.choices(pool,k=n0*mult); cs=rs.choices(pool,k=n1*mult)
                gr[est]=([tratar_amostra(x,pr,pv,pl,cc,rs) for x in ts],[x[0] for x in cs])
            delta,lo,hi=contraste(gr); efeitos.append(delta*10)
            ic_pos+=int(lo>0); atende+=int(lo>0 and delta>META_CENTAVOS)
        med,var=media_var(efeitos); ordenado=sorted(efeitos)
        mc.append((nome,519*mult,N_REPS,med,sqrt(var/N_REPS),
          ordenado[int(.025*(N_REPS-1))],ordenado[int(.975*(N_REPS-1))],
          ic_pos,atende,ic_pos/N_REPS,atende/N_REPS,'SENSIBILIDADE_MODELO_NAO_PODER_VALIDADO'))
schema_mc='''cenario STRING,n_por_grupo LONG,repeticoes LONG,media_incremento_1000_brl DOUBLE,
 erro_monte_carlo_media_brl DOUBLE,p025_incremento_1000_brl DOUBLE,p975_incremento_1000_brl DOUBLE,
 replicas_ic_positivo LONG,replicas_criterio LONG,frequencia_ic_positivo DOUBLE,frequencia_criterio DOUBLE,interpretacao STRING'''
spark.createDataFrame(mc,schema_mc).createOrReplaceTempView('pg_sim_sensibilidade')

# COMMAND ----------

violacoes=scalar(f'''SELECT COUNT(*) FROM {A} a LEFT JOIN {EL} e ON a.episodio_id=e.episodio_id
 WHERE e.episodio_id IS NULL OR e.elegivel_simulacao<>1 OR e.base_piloto_30d<>1 OR e.cartoes_bloqueados<>0 OR e.sinais_seguranca_30d<>0''')
protec=[(nome,int(violacoes),0,None,None,None,None,'SOMENTE_VALIDACAO_SINTETICA','BLOQUEADO_SEM_DADOS_OPERACIONAIS') for nome,*_ in cenarios]
schema_p='''cenario STRING,violacoes_eligibilidade_teste LONG,contatos_reais_executados LONG,reclamacoes_reais LONG,
 descadastros_reais LONG,entregas_reais LONG,custo_real_centavos LONG,escopo STRING,liberacao STRING'''
spark.createDataFrame(protec,schema_p).createOrReplaceTempView('pg_sim_protecoes')
checks=[]
def teste(n,q,esp=0):
    obs=int(scalar(q)); esp=int(esp); checks.append((RUN,n,obs,esp,'APROVADO' if obs==esp else 'REPROVADO'))
D='pg_sim_desfechos'; R='pg_sim_efeitos'; P='pg_sim_protecoes'; SENS='pg_sim_sensibilidade'; N=len(cenarios)
teste('desfechos_total',f'SELECT COUNT(*) FROM {D}',1038*N)
teste('desfechos_chave',f'SELECT COUNT(*) FROM (SELECT cenario,cliente_id FROM {D} GROUP BY cenario,cliente_id HAVING COUNT(*)<>1) z')
teste('cenarios_total',f'SELECT COUNT(DISTINCT cenario) FROM {D}',N)
teste('todos_grupos',f'''SELECT COUNT(*) FROM (SELECT cenario,grupo,COUNT(*) n FROM {D} GROUP BY cenario,grupo) z WHERE n<>519 OR grupo NOT IN ('{T}','{C0}')''')
teste('grupos_origem',f'''SELECT COUNT(*) FROM {D} d LEFT JOIN {A} a ON d.cliente_id=a.cliente_id AND d.episodio_id=a.episodio_id
 WHERE a.episodio_id IS NULL OR a.grupo<>d.grupo OR a.estrato<>d.estrato OR a.valor_centavos<>d.valor_centavos''')
teste('historico_origem',f'''SELECT COUNT(*) FROM {D} d LEFT JOIN {B} b ON d.episodio_id=b.episodio_id
 WHERE b.episodio_id IS NULL OR d.y0_contribuicao_centavos<>b.contribuicao_30d_centavos OR d.confirmou_7d_historico<>b.confirmou_7d
 OR d.recorrente_30d_historico<>b.recorrente_30d OR d.aprovou_30d_historico<>b.aprovou_30d''')
teste('probabilidades',f'''SELECT COUNT(*) FROM {D} WHERE resposta_bp NOT BETWEEN 0 AND 10000 OR reversao_bp<0 OR perda_bp<0
 OR reversao_bp+perda_bp>10000 OR sorteio_resposta NOT BETWEEN 0 AND 9999 OR sorteio_financeiro NOT BETWEEN 0 AND 9999''')
teste('potencial_incremental',f'''SELECT COUNT(*) FROM {D} WHERE confirmacao_extra_potencial<>CASE WHEN aprovou_30d_historico=0 AND sorteio_resposta<resposta_bp THEN 1 ELSE 0 END''')
teste('reversao_perda_exclusivas',f'''SELECT COUNT(*) FROM {D} WHERE reversao_extra_potencial+perda_extra_potencial>confirmacao_extra_potencial
 OR reversao_extra_potencial<>CASE WHEN confirmacao_extra_potencial=1 AND sorteio_financeiro<reversao_bp THEN 1 ELSE 0 END
 OR perda_extra_potencial<>CASE WHEN confirmacao_extra_potencial=1 AND sorteio_financeiro>=reversao_bp AND sorteio_financeiro<reversao_bp+perda_bp THEN 1 ELSE 0 END''')
teste('valor_extra',f'''SELECT COUNT(*) FROM {D} WHERE volume_extra_potencial_centavos<>CASE WHEN confirmacao_extra_potencial=1 AND reversao_extra_potencial=0 THEN valor_centavos ELSE 0 END
 OR perda_extra_potencial_centavos<>perda_extra_potencial*valor_centavos''')
teste('receita_custo_extra',f'''SELECT COUNT(*) FROM {D} WHERE receita_extra_potencial_centavos<>CASE WHEN confirmacao_extra_potencial=1 AND reversao_extra_potencial=0 THEN CAST(FLOOR(valor_centavos*120/10000) AS BIGINT) ELSE 0 END
 OR custo_extra_potencial_centavos<>CASE WHEN confirmacao_extra_potencial=1 THEN CAST(FLOOR(valor_centavos*25/10000) AS BIGINT)+8 ELSE 0 END''')
teste('y1_identidade',f'''SELECT COUNT(*) FROM {D} WHERE y1_contribuicao_centavos<>y0_contribuicao_centavos+receita_extra_potencial_centavos
 -custo_extra_potencial_centavos-perda_extra_potencial_centavos-custo_premissa_centavos''')
teste('intencao_de_tratar',f'''SELECT COUNT(*) FROM {D} WHERE contribuicao_liquida_modelada_centavos<>CASE WHEN grupo='{T}' THEN y1_contribuicao_centavos ELSE y0_contribuicao_centavos END
 OR custo_intervencao_modelado_centavos<>CASE WHEN grupo='{T}' THEN custo_premissa_centavos ELSE 0 END''')
teste('sem_extra_controle',f'''SELECT COUNT(*) FROM {D} WHERE grupo='{C0}' AND (confirmacao_extra_atribuida<>0 OR reversao_extra_atribuida<>0 OR perda_extra_atribuida<>0)''')
teste('extra_no_tratamento',f'''SELECT COUNT(*) FROM {D} WHERE grupo='{T}' AND (confirmacao_extra_atribuida<>confirmacao_extra_potencial OR reversao_extra_atribuida<>reversao_extra_potencial OR perda_extra_atribuida<>perda_extra_potencial)''')
teste('historico_controle_integral',f'''SELECT COUNT(*) FROM {D} d JOIN {B} b ON d.episodio_id=b.episodio_id WHERE d.grupo='{C0}'
 AND (d.volume_modelado_centavos<>b.volume_liquido_30d_centavos OR d.receita_modelada_centavos<>b.receita_30d_centavos
 OR d.custo_financeiro_modelado_centavos<>b.custo_30d_centavos OR d.perda_modelada_centavos<>b.perda_30d_centavos OR d.aprovou_7d_modelado<>b.aprovou_7d)''')
teste('ledger_modelado_reconciliado',f'''SELECT COUNT(*) FROM {D} d JOIN {B} b ON d.episodio_id=b.episodio_id WHERE
 d.volume_modelado_centavos<>b.volume_liquido_30d_centavos+CASE WHEN d.grupo='{T}' THEN d.volume_extra_potencial_centavos ELSE 0 END
 OR d.receita_modelada_centavos<>b.receita_30d_centavos+CASE WHEN d.grupo='{T}' THEN d.receita_extra_potencial_centavos ELSE 0 END
 OR d.custo_financeiro_modelado_centavos<>b.custo_30d_centavos+CASE WHEN d.grupo='{T}' THEN d.custo_extra_potencial_centavos ELSE 0 END
 OR d.perda_modelada_centavos<>b.perda_30d_centavos+CASE WHEN d.grupo='{T}' THEN d.perda_extra_potencial_centavos ELSE 0 END''')
teste('confirmacao_modelada',f'''SELECT COUNT(*) FROM {D} d JOIN {B} b ON d.episodio_id=b.episodio_id WHERE
 d.confirmou_7d_modelado<>b.confirmou_7d+d.confirmacao_extra_atribuida OR d.aprovou_7d_modelado<>b.aprovou_7d+d.confirmacao_extra_atribuida
 OR d.confirmou_7d_modelado>d.aprovou_7d_modelado OR d.aprovou_7d_modelado NOT BETWEEN 0 AND 1''')
teste('recorrencia_nao_modelada',f'SELECT COUNT(*) FROM {D} WHERE recorrente_30d_modelado<>recorrente_30d_historico')
teste('contribuicao_identidade',f'''SELECT COUNT(*) FROM {D} WHERE contribuicao_liquida_modelada_centavos<>receita_modelada_centavos-custo_financeiro_modelado_centavos-perda_modelada_centavos-custo_intervencao_modelado_centavos
 OR volume_modelado_centavos<0 OR receita_modelada_centavos<0 OR custo_financeiro_modelado_centavos<0 OR perda_modelada_centavos<0''')
teste('placebo_potenciais_iguais',f"SELECT COUNT(*) FROM {D} WHERE cenario='00_PLACEBO_HISTORICO' AND (y0_contribuicao_centavos<>y1_contribuicao_centavos OR confirmacao_extra_potencial<>0 OR custo_intervencao_modelado_centavos<>0)")
teste('sem_resposta_custo',f"SELECT COUNT(*) FROM {D} WHERE cenario='01_SEM_RESPOSTA' AND (confirmacao_extra_potencial<>0 OR y1_contribuicao_centavos<>y0_contribuicao_centavos-20)")
teste('resumos',f'SELECT COUNT(*) FROM {R}',N)
teste('resumo_chave',f'SELECT COUNT(*)-COUNT(DISTINCT cenario) FROM {R}')
teste('parametros_reconciliados',f'''SELECT COUNT(*) FROM {D} d JOIN {R} r ON d.cenario=r.cenario
 WHERE d.resposta_bp<>r.resposta_bp OR d.reversao_bp<>r.reversao_bp OR d.perda_bp<>r.perda_bp
 OR d.custo_premissa_centavos<>r.custo_premissa_centavos''')
teste('resumo_reconciliado',f'''WITH a AS (SELECT cenario,
 SUM(CASE WHEN grupo='{T}' THEN contribuicao_liquida_modelada_centavos ELSE 0 END) t,
 SUM(CASE WHEN grupo='{C0}' THEN contribuicao_liquida_modelada_centavos ELSE 0 END) c,
 SUM(custo_intervencao_modelado_centavos) custo,SUM(confirmacao_extra_atribuida) extras
 FROM {D} GROUP BY cenario)
 SELECT COUNT(*) FROM {R} r JOIN a ON r.cenario=a.cenario WHERE r.contribuicao_t_centavos<>a.t OR r.contribuicao_c_centavos<>a.c
 OR r.custo_intervencao_t_centavos<>a.custo OR r.confirmacoes_extras_t<>a.extras''')
teste('criterio_financeiro',f'''SELECT COUNT(*) FROM {R} WHERE criterio_financeiro_simulado<>CASE WHEN cenario<>'00_PLACEBO_HISTORICO'
 AND incremento_1000_brl>250 AND ic95_inf_1000_brl>0 THEN 1 ELSE 0 END
 OR ic95_inf_1000_brl>incremento_1000_brl OR ic95_sup_1000_brl<incremento_1000_brl''')
teste('placebo_zero_efeito_modelado',f"SELECT COUNT(*) FROM {R} WHERE cenario='00_PLACEBO_HISTORICO' AND (incremento_esperado_modelo_1000_brl<>0 OR incremento_potencial_realizado_1000_brl<>0)")
teste('sensibilidade_total',f'SELECT COUNT(*) FROM {SENS}',(N-1)*2)
teste('sensibilidade_chave',f'SELECT COUNT(*) FROM (SELECT cenario,n_por_grupo FROM {SENS} GROUP BY cenario,n_por_grupo HAVING COUNT(*)<>1) z')
teste('sensibilidade_replicas',f'''SELECT COUNT(*) FROM {SENS} WHERE repeticoes<>{N_REPS} OR n_por_grupo NOT IN (519,1038)
 OR replicas_criterio>replicas_ic_positivo OR replicas_ic_positivo>repeticoes OR replicas_criterio<0
 OR frequencia_ic_positivo NOT BETWEEN 0 AND 1 OR frequencia_criterio NOT BETWEEN 0 AND 1 OR p025_incremento_1000_brl>p975_incremento_1000_brl''')
teste('protecoes_total',f'SELECT COUNT(*) FROM {P}',N)
teste('protecao_elegibilidade',f'SELECT SUM(violacoes_eligibilidade_teste) FROM {P}')
teste('sem_contato',f'SELECT SUM(contatos_reais_executados) FROM {P}')
teste('metricas_indisponiveis',f'''SELECT COUNT(*) FROM {P} WHERE reclamacoes_reais IS NOT NULL OR descadastros_reais IS NOT NULL
 OR entregas_reais IS NOT NULL OR custo_real_centavos IS NOT NULL''')
teste('nao_liberar',f"SELECT COUNT(*) FROM {R} WHERE decisao_operacional<>'NAO_LIBERAR_SEM_VALIDACAO_REAL'")
# Auditoria adicional Python: os mesmos sorteios e monotonicidade da resposta entre 3, 10, 25%.
resp=[{r[pos['cliente_id']] for r in modelos[n] if r[pos['confirmacao_extra_potencial']]} for n,*_ in cenarios[2:5]]
assert resp[0]<=resp[1]<=resp[2]
assert all(r['aprovou_30d'] or r['eventos_financeiros_30d']==0 for r in base)
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks), [x for x in checks if x[-1]!='APROVADO']
print(f'RECONCILIACOES SIMULACAO CRM: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

views={'desfechos_simulados_crm':'pg_sim_desfechos','efeitos_simulados_crm':'pg_sim_efeitos',
 'sensibilidade_amostra_crm':'pg_sim_sensibilidade','protecoes_simulacao_crm':'pg_sim_protecoes'}
for nome,v in views.items():
    dest=f'{G}.{nome}_{U}'
    spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {v}')
    for x,y in [(dest,v),(v,dest)]:
        assert scalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0,dest
    print(dest,scalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_experimento_id',pf.lit(ex.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_simulacao_crm_{U}')
spark.createDataFrame([(RUN,ex.execucao_id,len(checks),len(views),N,N_REPS,VERSAO,'APROVADO')],
 'execucao_id STRING, execucao_experimento_id STRING, testes LONG, tabelas LONG, cenarios LONG, repeticoes LONG, versao STRING, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO'")==1
display(spark.sql(f'''SELECT cenario,resposta_bp/100.0 resposta_condicional_pct,confirmados_t,confirmados_c,perdas_extras_t,
 ROUND(incremento_1000_brl,2) saldo_1000_brl,ROUND(ic95_inf_1000_brl,2) ic95_inf,ROUND(ic95_sup_1000_brl,2) ic95_sup,
 ROUND(incremento_esperado_modelo_1000_brl,2) esperado_modelo_1000_brl,
 ROUND(resposta_equilibrio_pct,2) resposta_equilibrio_pct,ROUND(resposta_meta_pct,2) resposta_meta_pct,
 criterio_financeiro_simulado,decisao_operacional FROM {G}.efeitos_simulados_crm_{U} ORDER BY cenario'''))
display(spark.sql(f'''SELECT cenario,n_por_grupo,repeticoes,ROUND(media_incremento_1000_brl,2) saldo_medio_1000_brl,
 ROUND(100*frequencia_ic_positivo,2) ic_positivo_pct,ROUND(100*frequencia_criterio,2) criterio_pct,
 ROUND(p025_incremento_1000_brl,2) p025,ROUND(p975_incremento_1000_brl,2) p975
 FROM {G}.sensibilidade_amostra_crm_{U} ORDER BY cenario,n_por_grupo'''))
display(spark.sql(f'SELECT * FROM {G}.protecoes_simulacao_crm_{U} ORDER BY cenario'))
print('Placebo = historico sem intervencao. Demais cenarios = premissas artificiais, nao eficacia. IC e Monte Carlo ilustrativos, sem potencia validada. Sem contatos, sem autorizacao operacional; indicadores reais indisponiveis.')
print(f'SIMULACAO CRM: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)} | Cenarios: {N} | Replicas por configuracao: {N_REPS}')