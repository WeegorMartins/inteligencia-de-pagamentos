# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from datetime import datetime, timedelta, timezone
from random import Random
from collections import defaultdict, Counter

SEED = 20251125
N_CLIENTES = 1000
N_CARTOES = 1200
UTC = timezone.utc
INICIO = datetime(2025, 1, 1, tzinfo=UTC)
CORTE = datetime(2026, 1, 1, tzinfo=UTC)  # exclusivo
LOTE = 'piloto_cadastro_v1'
VERSAO = '1.0.0'
CATALOGO = 'workspace'
ESQUEMA = 'pagamentos_bronze'
assert 0 < N_CLIENTES <= N_CARTOES <= 2 * N_CLIENTES
print(f'Configuração: {N_CLIENTES} clientes | {N_CARTOES} cartões | seed {SEED}')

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
    rng = Random(SEED)
    clientes, cartoes, estados, relacionamento = [], [], [], []
    def estado(cid, data, status, motivo):
        estados.append((f'EST{len(estados)+1:07d}', cid, data, status, motivo))
    def preferencia(cid, data, canal, permitido):
        relacionamento.append((f'REL{len(relacionamento)+1:07d}', cid, data,
                              'PREFERENCIA', canal, permitido, 'PREFERENCIA_SIMULADA'))

    # Segmento inicial é premissa sintética, não segmentação CRM descoberta.
    for i in range(N_CLIENTES):
        cid = f'CLI{i+1:06d}'
        criado = instante(rng, datetime(2019,1,1,tzinfo=UTC), INICIO)
        segmento = rng.choices(['OCASIONAL','REGULAR','INTENSIVO'], [35,50,15])[0]
        clientes.append((cid, criado, segmento))
        for canal, prob in [('APP', .85), ('EMAIL', .65)]:
            permitido = rng.random() < prob
            preferencia(cid, criado, canal, permitido)
            if rng.random() < .12:
                preferencia(cid, instante(rng, INICIO, CORTE), canal, not permitido)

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
        limite = min(vencimento, CORTE)
        if rng.random() < .90 and ativado < limite:
            estado(cartao, ativado, 'ATIVO', 'DESBLOQUEIO')
            # Pequena fração de bloqueios persistentes de segurança.
            if rng.random() < .04 and (limite-ativado).total_seconds() > 2:
                bloqueio = instante(rng, ativado+timedelta(seconds=1), limite)
                estado(cartao, bloqueio, 'BLOQUEADO_SEGURANCA', 'SEGURANCA')
        if vencimento < CORTE:
            estado(cartao, vencimento, 'VENCIDO', 'VALIDADE_EXPIRADA')
    return {'clientes': clientes, 'cartoes': cartoes,
            'estados_cartao': estados, 'eventos_relacionamento': relacionamento}

# COMMAND ----------

bases = gerar_cadastro()
for nome, linhas in bases.items():
    print(f'{nome}: {len(linhas):,} registros')

# COMMAND ----------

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
    assert all(clientes[x[1]][1] <= x[2] < CORTE and x[3] > x[2] for x in k)
    assert set(por_cartao) == set(cartoes)
    transicoes = {'NAO_DESBLOQUEADO': {'ATIVO','VENCIDO'},
                  'ATIVO': {'BLOQUEADO_SEGURANCA','VENCIDO'},
                  'BLOQUEADO_SEGURANCA': {'VENCIDO'}, 'VENCIDO': set()}
    for cid, registros in por_cartao.items():
        h = sorted(registros, key=lambda x: x[2])
        assert h[0][2] == cartoes[cid][2] and h[0][3] == 'NAO_DESBLOQUEADO'
        assert all(cartoes[cid][2] <= x[2] < CORTE for x in h)
        assert all(a[2] < z[2] and z[3] in transicoes[a[3]] for a,z in zip(h,h[1:]))
        assert (h[-1][3] == 'VENCIDO') == (cartoes[cid][3] < CORTE)
        if h[-1][3] == 'VENCIDO':
            assert h[-1][2] == cartoes[cid][3]
    assert all(x[1] in clientes and clientes[x[1]][1] <= x[2] < CORTE for x in r)
    assert set(por_preferencia) == {(cid, canal) for cid in clientes for canal in ['APP','EMAIL']}
    for (cid, canal), h in por_preferencia.items():
        h = sorted(h, key=lambda x:x[2])
        assert h[0][2] == clientes[cid][1]
        assert all(a[2] < z[2] and a[5] != z[5] for a,z in zip(h,h[1:]))
    assert b == gerar_cadastro(), 'Falha de reprodução com a mesma seed'
    return Counter(max(h,key=lambda x:x[2])[3] for h in por_cartao.values())

estados_finais = validar_cadastro(bases)
print('VALIDACAO DO GERADOR: APROVADO')
print('Último estado de cada cartão até o corte:', dict(sorted(estados_finais.items())))

# COMMAND ----------

from pyspark.sql import functions as F
spark.conf.set('spark.sql.session.timeZone','UTC')
contratos = {
    'clientes': 'cliente_id STRING, criado_em TIMESTAMP, segmento_inicial STRING',
    'cartoes': 'cartao_id STRING, cliente_id STRING, emitido_em TIMESTAMP, vencimento_em TIMESTAMP, modalidade STRING',
    'estados_cartao': 'evento_estado_id STRING, cartao_id STRING, evento_em TIMESTAMP, estado STRING, motivo STRING',
    'eventos_relacionamento': 'evento_relacionamento_id STRING, cliente_id STRING, evento_em TIMESTAMP, tipo STRING, canal STRING, permitido BOOLEAN, motivo STRING'
}
chaves = {'clientes':'cliente_id','cartoes':'cartao_id','estados_cartao':'evento_estado_id',
          'eventos_relacionamento':'evento_relacionamento_id'}
# O overwrite é deliberadamente limitado às tabelas descartáveis `_piloto` deste projeto.
assert CATALOGO == 'workspace' and ESQUEMA == 'pagamentos_bronze'
for nome, linhas in bases.items():
    destino = f'{CATALOGO}.{ESQUEMA}.{nome}_piloto'
    df = (spark.createDataFrame(linhas, schema=contratos[nome])
          .withColumn('lote_id', F.lit(LOTE))
          .withColumn('origem', F.lit('SINTETICA'))
          .withColumn('versao_gerador', F.lit(VERSAO))
          .withColumn('ingestao_em', F.current_timestamp()))
    df.write.format('delta').mode('overwrite').saveAsTable(destino)
    print(f'Gravada: {destino}')

# COMMAND ----------

resumo = []
for nome, linhas in bases.items():
    destino = f'{CATALOGO}.{ESQUEMA}.{nome}_piloto'
    chave = chaves[nome]
    x = spark.sql(f'SELECT COUNT(*) AS total, COUNT(DISTINCT {chave}) AS ids FROM {destino}').first()
    ok = x['total'] == x['ids'] == len(linhas)
    resumo.append((nome, len(linhas), x['total'], x['ids'], 'APROVADO' if ok else 'REPROVADO'))

# Validação de relacionamentos após a gravação.
for filha, pai, chave in [('cartoes','clientes','cliente_id'),
                          ('estados_cartao','cartoes','cartao_id'),
                          ('eventos_relacionamento','clientes','cliente_id')]:
    n = spark.sql(f'''SELECT COUNT(*) AS n FROM {CATALOGO}.{ESQUEMA}.{filha}_piloto f
        LEFT ANTI JOIN {CATALOGO}.{ESQUEMA}.{pai}_piloto p ON f.{chave} = p.{chave}''').first()['n']
    assert n == 0, f'Referências inválidas em {filha}: {n}'
display(spark.createDataFrame(resumo, 'tabela STRING, esperado LONG, gravado LONG, ids_distintos LONG, resultado STRING'))
assert all(x[-1] == 'APROVADO' for x in resumo)
print('VALIDACAO DAS TABELAS BRONZE PILOTO: APROVADO | Referências inválidas: 0')