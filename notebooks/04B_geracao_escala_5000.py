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
from uuid import uuid4

N_CLIENTES = 1000  # por lote
N_CARTOES = 1200
N_LOTES = 5
SUFIXO = 'escala_5000'
assert N_LOTES == 5 and SUFIXO == 'escala_5000'
UTC = timezone.utc
INICIO_CAD = datetime(2025,1,1,tzinfo=UTC)
CORTE_CAD = datetime(2026,1,1,tzinfo=UTC)
INICIO = datetime(2025,1,1)
CORTE = datetime(2026,1,1)
B = 'workspace.pagamentos_bronze'
C = 'workspace.pagamentos_controle'
EXECUCAO = str(uuid4())
VERSAO = '1.1.0'

def utc_naive(t):
    return t.astimezone(UTC).replace(tzinfo=None) if t.tzinfo else t

# COMMAND ----------

def instante(rng, inicio, fim):
    # Intervalo [inicio, fim), em segundos UTC.
    segundos = int((fim - inicio).total_seconds())
    assert segundos > 0
    return inicio + timedelta(seconds=rng.randrange(segundos))


def quatro_anos(data):
    try:
        return data.replace(year=data.year + 4)
    except ValueError:
        return data.replace(year=data.year + 4, day=28)


def gerar_cadastro():
    rng = Random(SEED_CAD)
    clientes, cartoes, estados, relacionamento = [], [], [], []
    def estado(cid, data, status, motivo):
        estados.append((f'EST{len(estados)+1:07d}', cid, data, status, motivo))
    def preferencia(cid, data, canal, permitido):
        relacionamento.append((f'REL{len(relacionamento)+1:07d}', cid, data,
                              'PREFERENCIA', canal, permitido, 'PREFERENCIA_SIMULADA'))

    # Segmento inicial é premissa sintética, não segmentação CRM descoberta.
    for i in range(N_CLIENTES):
        cid = f'CLI{i+1:06d}'
        criado = instante(rng, datetime(2019,1,1,tzinfo=UTC), INICIO_CAD)
        segmento = rng.choices(['OCASIONAL','REGULAR','INTENSIVO'], [35,50,15])[0]
        clientes.append((cid, criado, segmento))
        for canal, prob in [('APP', .85), ('EMAIL', .65)]:
            permitido = rng.random() < prob
            preferencia(cid, criado, canal, permitido)
            if rng.random() < .12:
                preferencia(cid, instante(rng, INICIO_CAD, CORTE_CAD), canal, not permitido)

    # Um cartão por cliente; 200 clientes recebem um segundo cartão.
    titulares = list(range(N_CLIENTES)) + rng.sample(range(N_CLIENTES), N_CARTOES-N_CLIENTES)
    for i, indice in enumerate(titulares):
        cid, criado, _ = clientes[indice]
        cartao = f'CAR{i+1:06d}'
        emitido = instante(rng, max(criado, datetime(2021,1,1,tzinfo=UTC)),
                           datetime(2025,11,1,tzinfo=UTC))
        vencimento = quatro_anos(emitido)
        cartoes.append((cartao, cid, emitido, vencimento, 'CREDITO'))
        estado(cartao, emitido, 'NAO_DESBLOQUEADO', 'EMISSAO')
        ativado = emitido + timedelta(days=rng.randint(0,45), seconds=1)
        limite = min(vencimento, CORTE_CAD)
        if rng.random() < .90 and ativado < limite:
            estado(cartao, ativado, 'ATIVO', 'DESBLOQUEIO')
            # Pequena fração de bloqueios persistentes de segurança.
            if rng.random() < .04 and (limite-ativado).total_seconds() > 2:
                bloqueio = instante(rng, ativado+timedelta(seconds=1), limite)
                estado(cartao, bloqueio, 'BLOQUEADO_SEGURANCA', 'SEGURANCA')
        if vencimento < CORTE_CAD:
            estado(cartao, vencimento, 'VENCIDO', 'VALIDADE_EXPIRADA')
    return {'clientes': clientes, 'cartoes': cartoes,
            'estados_cartao': estados, 'eventos_relacionamento': relacionamento}

# Testes do gerador cadastral

def validar_cadastro(b):
    c, k, e, r = (b[n] for n in ['clientes','cartoes','estados_cartao','eventos_relacionamento'])
    clientes = {x[0]: x for x in c}
    cartoes = {x[0]: x for x in k}
    por_cartao, por_preferencia = defaultdict(list), defaultdict(list)
    for x in e:
        por_cartao[x[1]].append(x)
    for x in r:
        por_preferencia[(x[1],x[4])].append(x)
    assert len(c) == len(clientes) == N_CLIENTES
    assert len(k) == len(cartoes) == N_CARTOES
    assert all(len({x[0] for x in linhas}) == len(linhas) for linhas in b.values())
    assert set(x[1] for x in k) == set(clientes)
    assert all(clientes[x[1]][1] <= x[2] < CORTE_CAD and x[3] > x[2] for x in k)
    assert set(por_cartao) == set(cartoes)
    transicoes = {'NAO_DESBLOQUEADO': {'ATIVO','VENCIDO'},
                  'ATIVO': {'BLOQUEADO_SEGURANCA','VENCIDO'},
                  'BLOQUEADO_SEGURANCA': {'VENCIDO'}, 'VENCIDO': set()}
    for cid, registros in por_cartao.items():
        h = sorted(registros, key=lambda x: x[2])
        assert h[0][2] == cartoes[cid][2] and h[0][3] == 'NAO_DESBLOQUEADO'
        assert all(cartoes[cid][2] <= x[2] < CORTE_CAD for x in h)
        assert all(a[2] < z[2] and z[3] in transicoes[a[3]] for a,z in zip(h,h[1:]))
        assert (h[-1][3] == 'VENCIDO') == (cartoes[cid][3] < CORTE_CAD)
        if h[-1][3] == 'VENCIDO':
            assert h[-1][2] == cartoes[cid][3]
    assert all(x[1] in clientes and clientes[x[1]][1] <= x[2] < CORTE_CAD for x in r)
    assert set(por_preferencia) == {(cid, canal) for cid in clientes for canal in ['APP','EMAIL']}
    for (cid, canal), h in por_preferencia.items():
        h = sorted(h, key=lambda x:x[2])
        assert h[0][2] == clientes[cid][1]
        assert all(a[2] < z[2] and a[5] != z[5] for a,z in zip(h,h[1:]))
    assert b == gerar_cadastro(), 'Falha de reprodução com a mesma seed'
    return Counter(max(h,key=lambda x:x[2])[3] for h in por_cartao.values())

# COMMAND ----------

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

# Testes do gerador transacional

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

# COMMAND ----------

contratos = {
 'clientes': 'cliente_id STRING, criado_em TIMESTAMP, segmento_inicial STRING',
 'cartoes': 'cartao_id STRING, cliente_id STRING, emitido_em TIMESTAMP, vencimento_em TIMESTAMP, modalidade STRING',
 'estados_cartao': 'evento_estado_id STRING, cartao_id STRING, evento_em TIMESTAMP, estado STRING, motivo STRING',
 'eventos_relacionamento': 'evento_relacionamento_id STRING, cliente_id STRING, evento_em TIMESTAMP, tipo STRING, canal STRING, permitido BOOLEAN, motivo STRING',
 'autorizacoes': 'linha_bruta_id STRING, tentativa_id STRING, cartao_id STRING, estabelecimento_id STRING, evento_em TIMESTAMP, valor_centavos LONG, moeda STRING, canal STRING, decisao STRING, motivo_recusa STRING',
 'eventos_financeiros': 'evento_financeiro_id STRING, tentativa_id STRING, evento_em TIMESTAMP, tipo STRING, valor_centavos LONG, receita_centavos LONG, custo_centavos LONG, perda_centavos LONG',
 'verdade_vinculos': 'tentativa_id STRING, episodio_verdade_id STRING'}
chaves = {n: s.split()[0] for n,s in contratos.items()}
destinos = {n: f'{C if n=="verdade_vinculos" else B}.{n}_{SUFIXO}' for n in contratos}

def lote_dados(i):
    global SEED_CAD, SEED
    # Sementes independentes e fixas; esta versão não reproduz o piloto como subconjunto.
    SEED_CAD = 20260000 + 2*i
    SEED = SEED_CAD + 1
    cad = gerar_cadastro()
    validar_cadastro(cad)
    entrada = tuple(cad[n] for n in ('clientes','cartoes','estados_cartao'))
    trans = gerar(entrada)
    nt, ne, nd = validar(trans, entrada)
    prefixo = f'L{i:03d}_'
    # IDs de entidades e vínculos exclusivos por lote. Estabelecimentos compartilhados.
    pos = {'clientes':(0,), 'cartoes':(0,1), 'estados_cartao':(0,1),
           'eventos_relacionamento':(0,1), 'autorizacoes':(0,1,2),
           'eventos_financeiros':(0,1), 'verdade_vinculos':(0,1)}
    dados = {**cad,**trans}
    for n, linhas in dados.items():
        dados[n] = [tuple(prefixo+x if j in pos[n] else x.replace(tzinfo=UTC) if isinstance(x,datetime) and x.tzinfo is None else x for j,x in enumerate(r)) for r in linhas]
    return dados, (nt, ne, nd)

# COMMAND ----------

from pyspark.sql import functions as F
spark.conf.set('spark.sql.session.timeZone','UTC')
# Um manifesto só é publicado após todos os testes finais. Remover exclusivamente o marcador antigo.
manifesto = f'{C}.manifesto_{SUFIXO}'
spark.sql(f'DROP TABLE IF EXISTS {manifesto}')
esperados = []
resumo_lotes = []
for i in range(1,N_LOTES+1):
    dados, (nt,ne,nd) = lote_dados(i)
    lote = f'L{i:03d}'
    for n, linhas in dados.items():
        assert destinos[n].endswith('_escala_5000')
        df = (spark.createDataFrame(linhas,contratos[n])
              .withColumn('lote_id',F.lit(lote))
              .withColumn('origem',F.lit('SINTETICA'))
              .withColumn('versao_gerador',F.lit(VERSAO))
              .withColumn('ingestao_em',F.current_timestamp()))
        df.write.format('delta').mode('overwrite' if i==1 else 'append').saveAsTable(destinos[n])
        esperados.append((lote,n,len(linhas)))
    resumo_lotes.append((lote,N_CLIENTES,N_CARTOES,nt,ne,nd))
    print(f'{lote}: {nt:,} tentativas | {ne:,} episódios verdadeiros | {nd:,} retransmissões')
    del dados, linhas, df
print('Geração concluída; validação das tabelas ainda pendente.')

# COMMAND ----------

testes=[]
def verificar(nome,observado,esperado):
    testes.append((nome,int(observado),int(esperado),'APROVADO' if observado==esperado else 'REPROVADO'))
def escalar(q): return spark.sql(q).first()[0]
for n,d in destinos.items():
    obs={r.lote_id:(r.total,r.ids) for r in spark.sql(f'SELECT lote_id, COUNT(*) total, COUNT(DISTINCT {chaves[n]}) ids FROM {d} GROUP BY lote_id').collect()}
    exp_lotes={l:q for l,t,q in esperados if t==n}
    verificar(f'{n}_lotes',len(obs),N_LOTES)
    verificar(f'{n}_contagem_por_lote',sum(obs.get(l)!=(q,q) for l,q in exp_lotes.items()),0)
    verificar(f'{n}_chave_global',escalar(f'SELECT COUNT(*)-COUNT(DISTINCT {chaves[n]}) FROM {d}'),0)
    verificar(f'{n}_origem',escalar(f"SELECT COUNT(*) FROM {d} WHERE origem IS NULL OR origem<>'SINTETICA' OR lote_id IS NULL"),0)
a=destinos['autorizacoes']; f=destinos['eventos_financeiros']; v=destinos['verdade_vinculos']
nt=sum(x[3] for x in resumo_lotes); ne=sum(x[4] for x in resumo_lotes); nd=sum(x[5] for x in resumo_lotes)
verificar('tentativas_distintas',escalar(f'SELECT COUNT(DISTINCT tentativa_id) FROM {a}'),nt)
verificar('duplicidades_intencionais',escalar(f'SELECT COUNT(*)-COUNT(DISTINCT tentativa_id) FROM {a}'),nd)
verificar('episodios_verdadeiros',escalar(f'SELECT COUNT(DISTINCT episodio_verdade_id) FROM {v}'),ne)
campos='tentativa_id,cartao_id,estabelecimento_id,evento_em,valor_centavos,moeda,canal,decisao,motivo_recusa'
verificar('tentativas_conflitantes',escalar(f'SELECT COUNT(*) FROM (SELECT tentativa_id FROM (SELECT DISTINCT {campos} FROM {a}) d GROUP BY tentativa_id HAVING COUNT(*)>1) z'),0)
for filha,pai,k in [('cartoes','clientes','cliente_id'),('estados_cartao','cartoes','cartao_id'),('eventos_relacionamento','clientes','cliente_id'),('autorizacoes','cartoes','cartao_id')]:
    verificar(f'orfao_{filha}',escalar(f'SELECT COUNT(*) FROM {destinos[filha]} x LEFT ANTI JOIN {destinos[pai]} y ON x.{k}=y.{k} AND x.lote_id=y.lote_id'),0)
verificar('financeiro_sem_aprovacao',escalar(f"SELECT COUNT(*) FROM {f} x LEFT ANTI JOIN (SELECT DISTINCT tentativa_id,lote_id FROM {a} WHERE decisao='APROVADA') y ON x.tentativa_id=y.tentativa_id AND x.lote_id=y.lote_id"),0)
verificar('tentativa_sem_verdade',escalar(f'SELECT COUNT(*) FROM (SELECT DISTINCT tentativa_id,lote_id FROM {a}) x LEFT ANTI JOIN {v} y ON x.tentativa_id=y.tentativa_id AND x.lote_id=y.lote_id'),0)
verificar('verdade_sem_tentativa',escalar(f'SELECT COUNT(*) FROM {v} x LEFT ANTI JOIN (SELECT DISTINCT tentativa_id,lote_id FROM {a}) y ON x.tentativa_id=y.tentativa_id AND x.lote_id=y.lote_id'),0)
# Publica auditoria mesmo em falha; manifesto de sucesso só após aprovação.
audit=(spark.createDataFrame(testes,'teste STRING, observado LONG, esperado LONG, status STRING').withColumn('execucao_id',F.lit(EXECUCAO)).withColumn('executado_em',F.current_timestamp()))
audit.write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_geracao_{SUFIXO}')
display(audit)
assert all(x[-1]=='APROVADO' for x in testes), 'Falha de validação; não prossiga.'
manifest=(spark.createDataFrame(esperados,'lote_id STRING, tabela STRING, registros LONG').withColumn('execucao_id',F.lit(EXECUCAO)).withColumn('status',F.lit('APROVADO')))
manifest.write.format('delta').mode('overwrite').saveAsTable(manifesto)
display(spark.createDataFrame(resumo_lotes,'lote_id STRING, clientes LONG, cartoes LONG, tentativas LONG, episodios_verdadeiros LONG, retransmissoes LONG'))
display(manifest.groupBy('tabela').agg(F.sum('registros').alias('registros')).orderBy('tabela'))
print(f'GERACAO ESCALA 5000: APROVADO | Testes: {len(testes)} | Tentativas: {nt} | Episódios verdadeiros: {ne} | Retransmissões: {nd}')