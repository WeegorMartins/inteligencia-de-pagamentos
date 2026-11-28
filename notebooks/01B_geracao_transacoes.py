# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from datetime import datetime, timedelta, timezone
from random import Random
from collections import defaultdict, Counter
from bisect import bisect_right
from math import exp

SEED = 20251126
INICIO = datetime(2025,1,1)
CORTE = datetime(2026,1,1)
BRONZE = 'workspace.pagamentos_bronze'
CONTROLE = 'workspace.pagamentos_controle'
LOTE = 'piloto_transacoes_v1'
VERSAO = '1.0.0'

def utc_naive(t):
    return t.astimezone(timezone.utc).replace(tzinfo=None) if t.tzinfo else t

def coletar_utc(tabela, campos, datas, ordenar=None):
    # Epoch em segundos evita depender do fuso local do processo Python.
    df = spark.table(tabela).selectExpr(*[f'CAST({c} AS BIGINT) AS {c}' if c in datas else c for c in campos])
    if ordenar: df = df.orderBy(ordenar)
    return [tuple(datetime.fromtimestamp(x,timezone.utc).replace(tzinfo=None) if c in datas else x
                  for c,x in zip(campos,r)) for r in df.collect()]

def carregar():
    spark.conf.set('spark.sql.session.timeZone','UTC')
    c = coletar_utc(f'{BRONZE}.clientes_piloto', ['cliente_id','criado_em','segmento_inicial'], {'criado_em'}, 'cliente_id')
    k = coletar_utc(f'{BRONZE}.cartoes_piloto', ['cartao_id','cliente_id','emitido_em','vencimento_em','modalidade'], {'emitido_em','vencimento_em'}, 'cartao_id')
    e = coletar_utc(f'{BRONZE}.estados_cartao_piloto', ['evento_estado_id','cartao_id','evento_em','estado','motivo'], {'evento_em'}, 'evento_estado_id')
    return c,k,e

cadastro = carregar()
assert tuple(map(len,cadastro)) == (1000,1200,2433), 'Cadastro piloto diferente do esperado'
print('Cadastro de origem:', tuple(map(len,cadastro)))

# COMMAND ----------

# Todas as probabilidades abaixo são premissas de laboratório, não dados de bancos.
# Ocorrências financeiras são simplificadas: confirmação e reversão integral.
FREQ = {'OCASIONAL': 1.4, 'REGULAR': 2.8, 'INTENSIVO': 5.5}
SAZONALIDADE = [0.92,0.90,1.0,0.97,1.02,1.0,0.98,1.0,1.0,1.05,1.30,1.38]

def poisson(rng, media):
    limite, p, k = exp(-media), 1.0, 0
    while p > limite:
        p *= rng.random(); k += 1
    return k-1

def preparar(cadastro):
    c,k,e = cadastro
    perfis = {r[0]:r[2] for r in c}
    hist = defaultdict(list)
    for _,cartao,t,estado,_ in e:
        hist[cartao].append((utc_naive(t),estado))
    hist = {cid:sorted(h) for cid,h in hist.items()}
    return perfis, hist, {cid:[x[0] for x in h] for cid,h in hist.items()}

def gerar(cadastro):
    rng = Random(SEED)
    rng_ids = Random(SEED+1)
    perfis,hist,tempos = preparar(cadastro)
    auth, fin, verdade = [], [], []
    episodio_n = 0
    def estado_em(cartao,t):
        pos = bisect_right(tempos[cartao],t)-1
        assert pos >= 0
        return hist[cartao][pos][1]
    def decisao(cartao,t,canal,valor):
        estado = estado_em(cartao,t)
        if estado != 'ATIVO':
            return 'RECUSADA', {'NAO_DESBLOQUEADO':'CARTAO_NAO_DESBLOQUEADO','VENCIDO':'CARTAO_VENCIDO','BLOQUEADO_SEGURANCA':'BLOQUEIO_SEGURANCA'}[estado]
        p = rng.random()
        # Pequena concentração operacional em 15–17 de agosto, apenas cenário sintético.
        falha = .08 if t.month==8 and 15<=t.day<=17 else .012
        financeiro = .035 + (.035 if valor>50000 else 0)
        if p < .008: return 'INDETERMINADA', None
        if p < .008+falha: return 'RECUSADA','FALHA_OPERACIONAL'
        if p < .008+falha+financeiro: return 'RECUSADA','LIMITE_INSUFICIENTE'
        if p < .008+falha+financeiro+.009: return 'RECUSADA','SUSPEITA_FRAUDE'
        if p < .008+falha+financeiro+.009+(.02 if canal=='ONLINE' else .006): return 'RECUSADA','FALHA_AUTENTICACAO'
        return 'APROVADA',None
    def financeiro(tid,t,valor,canal):
        if rng.random() < .025: return  # autorização sem confirmação observada
        tc = t + timedelta(hours=rng.randint(1,48))
        if tc >= CORTE: return
        receita = (valor*120)//10000  # 1,2% hipotético
        custo = (valor*25)//10000+8  # 0,25% + R$ 0,08 hipotéticos
        fin.append((f'FIN{len(fin)+1:09d}',tid,tc,'CONFIRMACAO',valor,receita,custo,0))
        if rng.random() < .025:
            tr = tc + timedelta(days=rng.randint(1,12))
            if tr < CORTE:
                # Reverte volume e receita, preserva custo já incorrido.
                fin.append((f'FIN{len(fin)+1:09d}',tid,tr,'REVERSAO',-valor,-receita,0,0))
        elif rng.random() < .002:
            tp = tc + timedelta(days=rng.randint(5,25))
            if tp < CORTE:
                # Perda isolada, sem duplicar reversão de volume/receita.
                fin.append((f'FIN{len(fin)+1:09d}',tid,tp,'PERDA',0,0,0,valor))
    for cartao,cliente,emissao,_,_ in sorted(cadastro[1]):
        emissao = utc_naive(emissao)
        for mes in range(1,13):
            inicio = max(INICIO,datetime(2025,mes,1),emissao)
            fim = datetime(2025,mes+1,1) if mes<12 else CORTE
            if inicio >= fim: continue
            media = FREQ[perfis[cliente]]*SAZONALIDADE[mes-1]*(fim-inicio).total_seconds()/(30*86400)
            for _ in range(poisson(rng,media)):
                t = inicio+timedelta(seconds=rng.randrange(int((fim-inicio).total_seconds())))
                # Menos intenções quando o cartão não está utilizável; ainda há falhas observáveis.
                if estado_em(cartao,t)!='ATIVO' and rng.random()<.72: continue
                episodio_n += 1
                ep = f'EPV{episodio_n:09d}'
                loja = f'ESTAB{rng.randint(1,350):04d}'
                canal = rng.choices(['PRESENCIAL','ONLINE'],[65,35])[0]
                valor = max(500,min(250000,round(rng.lognormvariate(9.3,1.0)/100)*100))
                for ordem in range(1,4):
                    tid = f'AUT{rng_ids.getrandbits(96):024x}'
                    d,m = decisao(cartao,t,canal,valor)
                    auth.append((tid,cartao,loja,t,valor,'BRL',canal,d,m))
                    verdade.append((tid,ep))
                    if d=='APROVADA':
                        financeiro(tid,t,valor,canal); break
                    # Sem novas tentativas simuladas por bloqueio de segurança, fraude ou vencimento.
                    chance = {None:0,'FALHA_OPERACIONAL':.66,'FALHA_AUTENTICACAO':.55,'LIMITE_INSUFICIENTE':.22,'CARTAO_NAO_DESBLOQUEADO':.35}.get(m,0)
                    if ordem==3 or rng.random()>=chance: break
                    t += timedelta(minutes=rng.choice([2,7,25,120,720,1440,2880]))
                    if t >= CORTE: break
    # Bronze preserva uma pequena fração de retransmissões idênticas (mesmo tentativa_id).
    brutas = [(f'RAW{rng_ids.getrandbits(96):024x}',)+r for r in auth]
    for r in rng.sample(auth, k=int(len(auth)*.012)):
        brutas.append((f'RAW{rng_ids.getrandbits(96):024x}',)+r)
    rng_ids.shuffle(brutas)
    rng_ids.shuffle(verdade)
    return {'autorizacoes':brutas,'eventos_financeiros':fin,'verdade_vinculos':verdade}

# COMMAND ----------

bases = gerar(cadastro)
for nome,linhas in bases.items(): print(nome, len(linhas))
print('Decisões por tentativa lógica:', dict(sorted(Counter(r[8] for r in {x[1]:x for x in bases['autorizacoes']}.values()).items())))
print('Motivos de recusa:', dict(sorted(Counter(r[9] for r in {x[1]:x for x in bases['autorizacoes']}.values() if r[8]=='RECUSADA').items())))
print('Eventos financeiros:', dict(sorted(Counter(r[3] for r in bases['eventos_financeiros']).items())))
print('Episódios verdadeiros:',len({r[1] for r in bases['verdade_vinculos']}))

# COMMAND ----------

def validar(b,cadastro):
    a,f,v = (b[n] for n in ['autorizacoes','eventos_financeiros','verdade_vinculos'])
    cartoes = {r[0]:utc_naive(r[2]) for r in cadastro[1]}
    _,hist,tempos = preparar(cadastro)
    assert all(len({r[0] for r in rows})==len(rows) for rows in (a,f,v))
    unicas = {}
    for r in a:
        raw,tid,cid,loja,t,val,moeda,canal,d,m = r
        assert cid in cartoes and max(INICIO,cartoes[cid])<=t<CORTE and val>0 and moeda=='BRL'
        assert d in ('APROVADA','RECUSADA','INDETERMINADA') and ((d=='RECUSADA')==(m is not None))
        estado = hist[cid][bisect_right(tempos[cid],t)-1][1]
        assert d!='APROVADA' or estado=='ATIVO'
        assert tid not in unicas or unicas[tid][1:]==r[1:]
        unicas[tid]=r
    assert set(unicas)=={r[0] for r in v}
    por_ep = defaultdict(list)
    for tid,ep in v: por_ep[ep].append(unicas[tid])
    for h in por_ep.values():
        h.sort(key=lambda x:x[4])
        assert 1<=len(h)<=3 and len({(x[2],x[3],x[5],x[7]) for x in h})==1
        assert all(x[8]!='APROVADA' for x in h[:-1])
        assert all(x[9] not in ('BLOQUEIO_SEGURANCA','SUSPEITA_FRAUDE','CARTAO_VENCIDO') for x in h[:-1])
        assert all(x[4]<y[4] for x,y in zip(h,h[1:]))
    por_fin = defaultdict(list)
    for r in f:
        _,tid,t,tipo,valor,rec,custo,perda=r
        assert tid in unicas and unicas[tid][8]=='APROVADA' and unicas[tid][4]<t<CORTE
        assert custo>=0 and perda>=0
        por_fin[tid].append(r)
    for tid,h in por_fin.items():
        h.sort(key=lambda x:x[2]); p=h[0]
        assert p[3]=='CONFIRMACAO' and p[4]==unicas[tid][5] and p[5]>=0 and p[7]==0
        assert len(h)<=2
        if len(h)==2:
            q=h[1]; assert q[2]>p[2]
            assert (q[3]=='REVERSAO' and q[4:]==(-p[4],-p[5],0,0)) or (q[3]=='PERDA' and q[4:]==(0,0,0,p[4]))
    assert len(a)-len(unicas)==int(len(unicas)*.012)
    assert b==gerar(cadastro), 'Reprodução falhou'
    return len(unicas),len(por_ep),len(a)-len(unicas)

n_tentativas,n_episodios,n_duplicatas = validar(bases,cadastro)
print('VALIDACAO DO GERADOR TRANSACIONAL: APROVADO')
print('Tentativas lógicas:',n_tentativas,'| Episódios:',n_episodios,'| Duplicatas intencionais:',n_duplicatas)

# COMMAND ----------

from pyspark.sql import functions as F
contratos = {
 'autorizacoes':'linha_bruta_id STRING, tentativa_id STRING, cartao_id STRING, estabelecimento_id STRING, evento_em TIMESTAMP, valor_centavos LONG, moeda STRING, canal STRING, decisao STRING, motivo_recusa STRING',
 'eventos_financeiros':'evento_financeiro_id STRING, tentativa_id STRING, evento_em TIMESTAMP, tipo STRING, valor_centavos LONG, receita_centavos LONG, custo_centavos LONG, perda_centavos LONG',
 'verdade_vinculos':'tentativa_id STRING, episodio_verdade_id STRING'}
destinos = {n:f'{CONTROLE if n=="verdade_vinculos" else BRONZE}.{n}_piloto' for n in bases}
for n,linhas in bases.items():
    # As datas da simulação são UTC; declarar explicitamente o fuso para a conversão Python/Spark.
    linhas_utc = [tuple(x.replace(tzinfo=timezone.utc) if isinstance(x,datetime) else x for x in r) for r in linhas]
    df=(spark.createDataFrame(linhas_utc,contratos[n]).withColumn('lote_id',F.lit(LOTE))
        .withColumn('origem',F.lit('SINTETICA')).withColumn('versao_gerador',F.lit(VERSAO)).withColumn('ingestao_em',F.current_timestamp()))
    df.write.format('delta').mode('overwrite').saveAsTable(destinos[n])
    print('Gravada:',destinos[n])

# COMMAND ----------

chaves={'autorizacoes':'linha_bruta_id','eventos_financeiros':'evento_financeiro_id','verdade_vinculos':'tentativa_id'}
resumo=[]
for n,destino in destinos.items():
    r=spark.sql(f'SELECT COUNT(*) total, COUNT(DISTINCT {chaves[n]}) ids FROM {destino}').first()
    ok=r.total==r.ids==len(bases[n]); resumo.append((n,len(bases[n]),r.total,r.ids,'APROVADO' if ok else 'REPROVADO'))
assert all(r[-1]=='APROVADO' for r in resumo)
a,f,v=(destinos[n] for n in ['autorizacoes','eventos_financeiros','verdade_vinculos'])
consultas={
 'cartao_inexistente':f'SELECT COUNT(*) n FROM {a} a LEFT ANTI JOIN {BRONZE}.cartoes_piloto c ON a.cartao_id=c.cartao_id',
 'financeiro_sem_aprovacao':f"SELECT COUNT(*) n FROM {f} f LEFT ANTI JOIN (SELECT DISTINCT tentativa_id FROM {a} WHERE decisao='APROVADA') a ON f.tentativa_id=a.tentativa_id",
 'tentativa_sem_verdade':f'SELECT COUNT(*) n FROM (SELECT DISTINCT tentativa_id FROM {a}) a LEFT ANTI JOIN {v} v ON a.tentativa_id=v.tentativa_id',
 'verdade_sem_tentativa':f'SELECT COUNT(*) n FROM {v} v LEFT ANTI JOIN (SELECT DISTINCT tentativa_id FROM {a}) a ON v.tentativa_id=a.tentativa_id'}
for n,q in consultas.items(): assert spark.sql(q).first().n==0,n
r=spark.sql(f'SELECT COUNT(*) total, COUNT(DISTINCT tentativa_id) tentativas FROM {a}').first()
assert r.tentativas==n_tentativas and r.total-r.tentativas==n_duplicatas
assert spark.sql(f'SELECT COUNT(DISTINCT episodio_verdade_id) n FROM {v}').first().n==n_episodios
# Verifica também conteúdo persistido integral (sem metadados operacionais).
for n,destino in destinos.items():
    campos=[s.strip().split()[0] for s in contratos[n].split(',')]
    gravado=set(coletar_utc(destino,campos,{'evento_em'} if 'evento_em' in campos else set()))
    assert gravado==set(bases[n]),f'Conteúdo persistido divergente: {n}'
display(spark.createDataFrame(resumo,'tabela STRING, esperado LONG, gravado LONG, ids_distintos LONG, resultado STRING'))
print(f'VALIDACAO TRANSACIONAL PILOTO: APROVADO | Referências inválidas: 0 | Duplicatas intencionais: {n_duplicatas}')