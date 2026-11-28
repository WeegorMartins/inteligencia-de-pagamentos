# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from datetime import datetime, timezone
from uuid import uuid4
spark.conf.set('spark.sql.session.timeZone', 'UTC')
B = 'workspace.pagamentos_bronze'
S = 'workspace.pagamentos_silver'
C = 'workspace.pagamentos_controle'
EXECUCAO = str(uuid4())
INICIO = '2025-01-01 00:00:00'
CORTE = '2026-01-01 00:00:00'
chaves = {'clientes':'cliente_id','cartoes':'cartao_id','estados_cartao':'evento_estado_id',
          'eventos_relacionamento':'evento_relacionamento_id','autorizacoes':'linha_bruta_id',
          'eventos_financeiros':'evento_financeiro_id'}
SUFIXO = 'escala_5000'
N_TENTATIVAS = 164279
N_RETRANSMISSOES = 1969
N_BRUTAS = 166248
# Manifesto criado somente depois dos 39 testes de geração.
manifesto = f'{C}.manifesto_{SUFIXO}'
linhas = spark.sql(f'SELECT lote_id,tabela,registros,execucao_id,status FROM {manifesto}').collect()
assert len(linhas)==35 and len({(r.lote_id,r.tabela) for r in linhas})==35
assert {r.lote_id for r in linhas}=={f'L{i:03d}' for i in range(1,6)}
assert {r.tabela for r in linhas}==set(chaves)|{'verdade_vinculos'}
assert all(r.status=='APROVADO' and r.registros>0 and r.execucao_id for r in linhas)
assert len({r.execucao_id for r in linhas})==1
EXECUCAO_GERACAO=linhas[0].execucao_id
agregado = {n:sum(r.registros for r in linhas if r.tabela==n) for n in chaves}
esperados = dict(zip(chaves,[5000,6000,12156,11189,166248,140257]))
assert agregado==esperados, f'Manifesto divergente: {agregado}'
assert sum(r.registros for r in linhas if r.tabela=='verdade_vinculos')==N_TENTATIVAS
# Confere que o manifesto pertence a uma geração com auditoria aprovada.
auditoria=spark.sql(f"SELECT COUNT(*) n, COUNT(DISTINCT teste) distintos, SUM(CASE WHEN status='APROVADO' THEN 1 ELSE 0 END) ok FROM {C}.auditoria_geracao_{SUFIXO} WHERE execucao_id='{EXECUCAO_GERACAO}'").first()
assert tuple(auditoria)==(39,39,39), 'Auditoria de geração incompleta.'
# Invalida exclusivamente marcador desta escala antes de reprocessar.
spark.sql(f'DROP TABLE IF EXISTS {C}.manifesto_silver_episodios_{SUFIXO}')
campos_auth = 'tentativa_id, cartao_id, estabelecimento_id, evento_em, valor_centavos, moeda, canal, decisao, motivo_recusa'
b = {n:f'{B}.{n}_escala_5000' for n in chaves}
s = {n:f'{S}.{n}_escala_5000' for n in chaves}
resultados = []
def testar(nome, consulta, esperado=0):
    observado = int(spark.sql(consulta).first()[0])
    resultados.append((EXECUCAO,nome,observado,esperado,'APROVADO' if observado==esperado else 'REPROVADO'))
    print(f'{nome}: {observado} | esperado: {esperado} | {resultados[-1][-1]}')
def gravar_auditoria():
    if resultados:
        from pyspark.sql import functions as F
        df = spark.createDataFrame(resultados, 'execucao_id STRING, teste_id STRING, observado LONG, esperado LONG, status STRING')
        df.withColumn('executado_em',F.current_timestamp()).withColumn('execucao_geracao_id',F.lit(EXECUCAO_GERACAO)).write.format('delta').mode('overwrite').saveAsTable(f'{C}.resultados_qualidade_escala_5000')
def portao():
    if any(r[-1]=='REPROVADO' for r in resultados):
        gravar_auditoria()
        raise AssertionError('Falha de qualidade. Interrompa e investigue os testes reprovados.')
print('Execução:', EXECUCAO)

# COMMAND ----------

for n,k in chaves.items():
    testar(f'bronze_{n}_total',f'SELECT COUNT(*) FROM {b[n]}',esperados[n])
    testar(f'bronze_{n}_chave',f'SELECT COUNT(*) - COUNT(DISTINCT {k}) FROM {b[n]}')
    testar(f'bronze_{n}_origem',f"SELECT COUNT(*) FROM {b[n]} WHERE origem IS NULL OR origem <> 'SINTETICA'")
a=b['autorizacoes']; f=b['eventos_financeiros']
testar('tentativas_nulas',f'SELECT COUNT(*) FROM {a} WHERE tentativa_id IS NULL')
# DISTINCT inclui o motivo nulo e todo o conteúdo de negócio; metadados não definem a tentativa.
testar('tentativas_conflitantes',f'''SELECT COUNT(*) FROM (
    SELECT tentativa_id FROM (SELECT DISTINCT {campos_auth} FROM {a}) p
    GROUP BY tentativa_id HAVING COUNT(*) > 1) x''')
testar('tentativas_logicas',f'SELECT COUNT(DISTINCT tentativa_id) FROM {a}',N_TENTATIVAS)
testar('retransmissoes',f'SELECT COUNT(*)-COUNT(DISTINCT tentativa_id) FROM {a}',N_RETRANSMISSOES)
testar('dominio_autorizacao',f'''SELECT COUNT(*) FROM {a} WHERE
 cartao_id IS NULL OR estabelecimento_id IS NULL OR evento_em IS NULL OR valor_centavos IS NULL OR valor_centavos <= 0
 OR moeda IS NULL OR moeda <> 'BRL' OR canal IS NULL OR canal NOT IN ('ONLINE','PRESENCIAL')
 OR decisao IS NULL OR decisao NOT IN ('APROVADA','RECUSADA','INDETERMINADA')
 OR (decisao = 'RECUSADA' AND (motivo_recusa IS NULL OR motivo_recusa NOT IN ('CARTAO_NAO_DESBLOQUEADO','CARTAO_VENCIDO','BLOQUEIO_SEGURANCA','FALHA_OPERACIONAL','LIMITE_INSUFICIENTE','SUSPEITA_FRAUDE','FALHA_AUTENTICACAO')))
 OR (decisao <> 'RECUSADA' AND motivo_recusa IS NOT NULL)
 OR evento_em < '{INICIO}' OR evento_em >= '{CORTE}' ''')
testar('dominio_financeiro',f'''SELECT COUNT(*) FROM {f} WHERE tentativa_id IS NULL OR evento_em IS NULL
 OR evento_em < '{INICIO}' OR evento_em >= '{CORTE}' OR tipo IS NULL OR tipo NOT IN ('CONFIRMACAO','REVERSAO','PERDA')
 OR valor_centavos IS NULL OR receita_centavos IS NULL OR custo_centavos IS NULL OR perda_centavos IS NULL
 OR custo_centavos < 0 OR perda_centavos < 0
 OR (tipo='CONFIRMACAO' AND (valor_centavos<=0 OR receita_centavos<0 OR perda_centavos<>0))
 OR (tipo='REVERSAO' AND (valor_centavos>=0 OR receita_centavos>0 OR custo_centavos<>0 OR perda_centavos<>0))
 OR (tipo='PERDA' AND (valor_centavos<>0 OR receita_centavos<>0 OR custo_centavos<>0 OR perda_centavos<=0))''')
portao()

# COMMAND ----------

consulta_auth = f'''SELECT {campos_auth}, MIN(linha_bruta_id) AS linha_bruta_referencia,
 COUNT(*) AS qtd_registros_brutos, COUNT(*)-1 AS qtd_retransmissoes
 FROM {a} GROUP BY {campos_auth}'''
consultas = {n:f'SELECT * FROM {b[n]}' for n in chaves if n!='autorizacoes'}
consultas['autorizacoes'] = consulta_auth
# Views temporárias: validações completas antes de materializar a camada.
v = {n:f'pg_stg_{n}' for n in chaves}
for n,q in consultas.items():
    spark.sql(f'CREATE OR REPLACE TEMP VIEW {v[n]} AS {q}')
print('Seis visões temporárias preparadas.')

# COMMAND ----------

u=v['autorizacoes']; f=v['eventos_financeiros']; k=v['cartoes']; e=v['estados_cartao']; c=v['clientes']; r=v['eventos_relacionamento']
for filha,pai,chave in [('cartoes','clientes','cliente_id'),('estados_cartao','cartoes','cartao_id'),('eventos_relacionamento','clientes','cliente_id'),('autorizacoes','cartoes','cartao_id'),('eventos_financeiros','autorizacoes','tentativa_id')]:
    testar(f'orfao_{filha}',f'SELECT COUNT(*) FROM {v[filha]} x LEFT JOIN {v[pai]} y ON x.{chave}=y.{chave} WHERE y.{chave} IS NULL')
testar('cartao_fora_cadastro',f'''SELECT COUNT(*) FROM {k} k JOIN {c} c ON k.cliente_id=c.cliente_id
 WHERE k.emitido_em IS NULL OR k.vencimento_em IS NULL OR c.criado_em IS NULL OR k.emitido_em<c.criado_em OR k.vencimento_em<=k.emitido_em OR k.emitido_em>='{CORTE}' ''')
testar('estado_fora_periodo',f'''SELECT COUNT(*) FROM {e} e JOIN {k} k ON e.cartao_id=k.cartao_id
 WHERE e.evento_em IS NULL OR e.evento_em<k.emitido_em OR e.evento_em>='{CORTE}' OR e.estado IS NULL
 OR e.estado NOT IN ('ATIVO','VENCIDO','NAO_DESBLOQUEADO','BLOQUEADO_SEGURANCA')''')
testar('estados_simultaneos',f'SELECT COUNT(*) FROM (SELECT cartao_id,evento_em FROM {e} GROUP BY cartao_id,evento_em HAVING COUNT(*)>1) x')
testar('preferencia_invalida',f'''SELECT COUNT(*) FROM {r} r JOIN {c} c ON r.cliente_id=c.cliente_id
 WHERE r.evento_em IS NULL OR r.evento_em<c.criado_em OR r.evento_em>='{CORTE}' OR r.tipo IS NULL OR r.tipo<>'PREFERENCIA'
 OR r.canal IS NULL OR r.canal NOT IN ('APP','EMAIL') OR r.permitido IS NULL''')
testar('autorizacao_antes_emissao',f'SELECT COUNT(*) FROM {u} a JOIN {k} k ON a.cartao_id=k.cartao_id WHERE a.evento_em<k.emitido_em')
# Estado vigente no instante da autorização, não o estado atual do cartão.
testar('estado_na_autorizacao_invalido',f'''WITH h AS (
 SELECT a.tentativa_id,a.decisao,a.motivo_recusa,e.estado,
 ROW_NUMBER() OVER(PARTITION BY a.tentativa_id ORDER BY e.evento_em DESC,e.evento_estado_id DESC) rn
 FROM {u} a LEFT JOIN {e} e ON a.cartao_id=e.cartao_id AND e.evento_em<=a.evento_em)
 SELECT COUNT(*) FROM h WHERE rn=1 AND (estado IS NULL OR
 (estado<>'ATIVO' AND (decisao<>'RECUSADA' OR motivo_recusa<>CASE estado WHEN 'VENCIDO' THEN 'CARTAO_VENCIDO' WHEN 'NAO_DESBLOQUEADO' THEN 'CARTAO_NAO_DESBLOQUEADO' WHEN 'BLOQUEADO_SEGURANCA' THEN 'BLOQUEIO_SEGURANCA' END)) OR
 (estado='ATIVO' AND motivo_recusa IN ('CARTAO_VENCIDO','CARTAO_NAO_DESBLOQUEADO','BLOQUEIO_SEGURANCA')))''')
testar('financeiro_sem_aprovacao_previa',f'''SELECT COUNT(*) FROM {f} f JOIN {u} a ON f.tentativa_id=a.tentativa_id
 WHERE a.decisao<>'APROVADA' OR f.evento_em<=a.evento_em''')
testar('sequencia_financeira_invalida',f'''WITH g AS (
 SELECT tentativa_id,COUNT(*) n,SUM(CASE WHEN tipo='CONFIRMACAO' THEN 1 ELSE 0 END) nc,
 SUM(CASE WHEN tipo='REVERSAO' THEN 1 ELSE 0 END) nr,SUM(CASE WHEN tipo='PERDA' THEN 1 ELSE 0 END) np,
 MAX(CASE WHEN tipo='CONFIRMACAO' THEN evento_em END) tc,MAX(CASE WHEN tipo<>'CONFIRMACAO' THEN evento_em END) ta,
 SUM(CASE WHEN tipo='CONFIRMACAO' THEN valor_centavos ELSE 0 END) vc,
 SUM(CASE WHEN tipo='REVERSAO' THEN valor_centavos ELSE 0 END) vr,
 SUM(CASE WHEN tipo='CONFIRMACAO' THEN receita_centavos ELSE 0 END) rc,
 SUM(CASE WHEN tipo='REVERSAO' THEN receita_centavos ELSE 0 END) rr,
 SUM(perda_centavos) perda FROM {f} GROUP BY tentativa_id)
 SELECT COUNT(*) FROM g JOIN {u} a ON g.tentativa_id=a.tentativa_id
 WHERE nc<>1 OR n>2 OR nr+np>1 OR (ta IS NOT NULL AND ta<=tc) OR vc<>a.valor_centavos
 OR (nr=1 AND (vr<>-vc OR rr<>-rc)) OR (np=1 AND perda<>vc)''')
portao()

# COMMAND ----------

for n in chaves:
    spark.sql(f'CREATE OR REPLACE TABLE {s[n]} USING DELTA AS SELECT * FROM {v[n]}')
    print('Gravada:',s[n])

# COMMAND ----------

for n,k in chaves.items():
    chave = 'tentativa_id' if n=='autorizacoes' else k
    esperado = N_TENTATIVAS if n=='autorizacoes' else esperados[n]
    testar(f'silver_{n}_total',f'SELECT COUNT(*) FROM {s[n]}',esperado)
    testar(f'silver_{n}_chave',f'SELECT COUNT(*)-COUNT(DISTINCT {chave}) FROM {s[n]}')
    for lado,orig,dest in [('ida',v[n],s[n]),('volta',s[n],v[n])]:
        testar(f'silver_{n}_conteudo_{lado}',f'SELECT COUNT(*) FROM (SELECT * FROM {orig} EXCEPT ALL SELECT * FROM {dest}) x')
sa=s['autorizacoes']; sf=s['eventos_financeiros']
testar('silver_linhas_brutas_reconciliadas',f'SELECT SUM(qtd_registros_brutos) FROM {sa}',N_BRUTAS)
testar('silver_retransmissoes',f'SELECT SUM(qtd_retransmissoes) FROM {sa}',N_RETRANSMISSOES)
for decisao in ('APROVADA','RECUSADA','INDETERMINADA'):
    n=int(spark.sql(f"SELECT COUNT(DISTINCT tentativa_id) FROM {b['autorizacoes']} WHERE decisao='{decisao}'").first()[0])
    testar(f'decisao_{decisao}',f"SELECT COUNT(*) FROM {sa} WHERE decisao='{decisao}'",n)
for tipo in ('CONFIRMACAO','REVERSAO','PERDA'):
    n=int(spark.sql(f"SELECT COUNT(*) FROM {b['eventos_financeiros']} WHERE tipo='{tipo}'").first()[0])
    testar(f'financeiro_{tipo}',f"SELECT COUNT(*) FROM {sf} WHERE tipo='{tipo}'",n)
gravar_auditoria()
resumo=spark.createDataFrame(resultados,'execucao_id STRING, teste_id STRING, observado LONG, esperado LONG, status STRING')
display(resumo.groupBy('status').count())
assert len(resultados)==69 and all(x[-1]=='APROVADO' for x in resultados),'Validação Silver reprovada; não prossiga.'
print(f'VALIDACAO SILVER ESCALA 5000: APROVADO | Testes: {len(resultados)} | Execução: {EXECUCAO}')

# COMMAND ----------

display(spark.sql(f'''SELECT decisao, motivo_recusa, COUNT(*) AS tentativas,
 SUM(valor_centavos) AS volume_tentativas_centavos FROM {sa}
 GROUP BY decisao,motivo_recusa ORDER BY tentativas DESC'''))
display(spark.sql(f'''SELECT tipo,COUNT(*) AS eventos,SUM(valor_centavos) AS volume_centavos,
 SUM(receita_centavos) AS receita_centavos,SUM(custo_centavos) AS custo_centavos,SUM(perda_centavos) AS perda_centavos,
 SUM(receita_centavos-custo_centavos-perda_centavos) AS contribuicao_centavos
 FROM {sf} GROUP BY tipo ORDER BY tipo'''))

# COMMAND ----------

spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'
C='workspace.pagamentos_controle'
A=f'{S}.autorizacoes_escala_5000'
F=f'{S}.eventos_financeiros_escala_5000'
K=f'{S}.cartoes_escala_5000'
V=f'{C}.verdade_vinculos_escala_5000'
M=f'{S}.vinculos_episodios_escala_5000'
E=f'{S}.episodios_escala_5000'
CORTE='2026-01-01 00:00:00'  # exclusivo, UTC
JANELA=48 # horas entre tentativas consecutivas; não é limite da duração total
MOTIVOS="'FALHA_OPERACIONAL','FALHA_AUTENTICACAO','LIMITE_INSUFICIENTE','CARTAO_NAO_DESBLOQUEADO'"
def escalar(q): return spark.sql(q).first()[0]
assert escalar(f'SELECT COUNT(*) FROM {A}')==N_TENTATIVAS
assert escalar(f'SELECT COUNT(DISTINCT tentativa_id) FROM {A}')==N_TENTATIVAS
assert escalar(f'SELECT COUNT(*) FROM {F}')==esperados['eventos_financeiros']
assert len(resultados)==69 and all(x[-1]=='APROVADO' for x in resultados)
N_APROVADAS=int(escalar(f"SELECT COUNT(*) FROM {A} WHERE decisao='APROVADA'"))
print('Origem Silver escala 5000 confirmada.')

# COMMAND ----------

def consulta_vinculos(horas):
    assert horas in (2,24,48)
    return f'''WITH anteriores AS (
      SELECT a.*,
        LAG(evento_em) OVER w AS anterior_em,
        LAG(decisao) OVER w AS anterior_decisao,
        LAG(motivo_recusa) OVER w AS anterior_motivo
      FROM {A} a
      WINDOW w AS (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal
                   ORDER BY evento_em,tentativa_id)
    ), limites AS (
      SELECT *, CASE WHEN anterior_em IS NULL OR anterior_decisao <> 'RECUSADA'
        OR anterior_motivo IS NULL OR anterior_motivo NOT IN ({MOTIVOS})
        OR unix_timestamp(evento_em)-unix_timestamp(anterior_em) <= 0
        OR unix_timestamp(evento_em)-unix_timestamp(anterior_em) > {horas*3600}
        THEN 1 ELSE 0 END AS novo
      FROM anteriores
    ), grupos AS (
      SELECT *, SUM(novo) OVER (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal
        ORDER BY evento_em,tentativa_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS grupo
      FROM limites
    )
    SELECT tentativa_id,cartao_id,estabelecimento_id,valor_centavos,moeda,canal,evento_em,decisao,motivo_recusa,
      FIRST_VALUE(tentativa_id) OVER (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal,grupo
        ORDER BY evento_em,tentativa_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS episodio_id,
      ROW_NUMBER() OVER (PARTITION BY cartao_id,estabelecimento_id,valor_centavos,moeda,canal,grupo
        ORDER BY evento_em,tentativa_id) AS ordem_tentativa
    FROM grupos'''
qmap=consulta_vinculos(JANELA)
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ep_mapa AS {qmap}')
print('Mapa estimado criado sem consultar a verdade sintética.')

# COMMAND ----------

qep=f'''WITH financeiro AS (
 SELECT tentativa_id,
   MIN(CASE WHEN tipo='CONFIRMACAO' THEN evento_em END) AS confirmacao_em,
   SUM(valor_centavos) AS volume_liquido_centavos,
   SUM(receita_centavos) AS receita_centavos,
   SUM(custo_centavos) AS custo_centavos,
   SUM(perda_centavos) AS perda_centavos
 FROM {F} GROUP BY tentativa_id
), agregado AS (
 SELECT m.episodio_id,m.cartao_id,k.cliente_id,m.estabelecimento_id,m.valor_centavos,m.moeda,m.canal,
   MIN(m.evento_em) AS inicio_em,MAX(m.evento_em) AS fim_em,COUNT(*) AS qtd_tentativas,
   MAX(CASE WHEN m.ordem_tentativa=1 THEN m.decisao END) AS decisao_inicial,
   MAX(CASE WHEN m.ordem_tentativa=1 THEN m.motivo_recusa END) AS motivo_inicial,
   MIN(CASE WHEN m.decisao='APROVADA' THEN m.evento_em END) AS aprovacao_em,
   SUM(CASE WHEN m.decisao='APROVADA' THEN 1 ELSE 0 END) AS qtd_aprovacoes,
   MIN(f.confirmacao_em) AS confirmacao_em,
   SUM(COALESCE(f.volume_liquido_centavos,0)) AS volume_liquido_centavos,
   SUM(COALESCE(f.receita_centavos,0)) AS receita_centavos,
   SUM(COALESCE(f.custo_centavos,0)) AS custo_centavos,
   SUM(COALESCE(f.perda_centavos,0)) AS perda_centavos
 FROM pg_ep_mapa m JOIN {K} k ON m.cartao_id=k.cartao_id
 LEFT JOIN financeiro f ON m.tentativa_id=f.tentativa_id
 GROUP BY m.episodio_id,m.cartao_id,k.cliente_id,m.estabelecimento_id,m.valor_centavos,m.moeda,m.canal
), flags AS (
 SELECT *, CASE WHEN decisao_inicial='RECUSADA' AND motivo_inicial IN ({MOTIVOS}) THEN 1 ELSE 0 END AS motivo_investigavel,
 CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(inicio_em)>86400 THEN 1 ELSE 0 END AS janela_24h_completa,
 CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(inicio_em)>604800 THEN 1 ELSE 0 END AS janela_7d_completa,
 CASE WHEN decisao_inicial='RECUSADA' AND aprovacao_em IS NOT NULL
 AND unix_timestamp(aprovacao_em)-unix_timestamp(inicio_em) BETWEEN 1 AND 86400 THEN 1 ELSE 0 END AS recuperou_24h,
 CASE WHEN decisao_inicial='RECUSADA' AND aprovacao_em IS NOT NULL
 AND unix_timestamp(aprovacao_em)-unix_timestamp(inicio_em) BETWEEN 1 AND 604800 THEN 1 ELSE 0 END AS recuperou_7d,
 CASE WHEN decisao_inicial='RECUSADA' AND confirmacao_em IS NOT NULL
 AND unix_timestamp(confirmacao_em)-unix_timestamp(inicio_em) BETWEEN 1 AND 604800 THEN 1 ELSE 0 END AS confirmou_7d
 FROM agregado
)
SELECT *, receita_centavos-custo_centavos-perda_centavos AS contribuicao_centavos FROM flags'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_ep_resumo AS {qep}')
print('Episódios estimados e eventos financeiros agregados.')

# COMMAND ----------

checks=[('mapa_total','SELECT COUNT(*) FROM pg_ep_mapa',N_TENTATIVAS),
 ('mapa_chave','SELECT COUNT(*)-COUNT(DISTINCT tentativa_id) FROM pg_ep_mapa',0),
 ('episodio_chave','SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM pg_ep_resumo',0),
 ('tentativas_reconciliadas','SELECT SUM(qtd_tentativas) FROM pg_ep_resumo',N_TENTATIVAS),
 ('aprovacoes_reconciliadas','SELECT SUM(qtd_aprovacoes) FROM pg_ep_resumo',N_APROVADAS),
 ('multiplas_aprovacoes','SELECT COUNT(*) FROM pg_ep_resumo WHERE qtd_aprovacoes>1',0),
 ('ordem_invalida','SELECT COUNT(*) FROM pg_ep_resumo WHERE inicio_em>fim_em OR (aprovacao_em IS NOT NULL AND aprovacao_em<inicio_em)',0),
 ('recuperacao_inconsistente','SELECT COUNT(*) FROM pg_ep_resumo WHERE recuperou_24h>recuperou_7d OR confirmou_7d>recuperou_7d',0)]
for campo in ['volume_liquido_centavos','receita_centavos','custo_centavos','perda_centavos']:
    origem='valor_centavos' if campo=='volume_liquido_centavos' else campo
    checks.append((f'reconcilia_{campo}',f'SELECT SUM({campo}) FROM pg_ep_resumo',escalar(f'SELECT SUM({origem}) FROM {F}')))
resultado=[]
for nome,q,esperado in checks:
    obtido=int(escalar(q)); resultado.append((nome,obtido,int(esperado),'APROVADO' if obtido==esperado else 'REPROVADO'))
display(spark.createDataFrame(resultado,'teste STRING, observado LONG, esperado LONG, status STRING'))
assert all(r[-1]=='APROVADO' for r in resultado),'Falha estrutural: não avance.'
print(f'TESTES DE EPISODIOS: {len(resultado)}/{len(resultado)} APROVADOS')

# COMMAND ----------

spark.sql(f'CREATE OR REPLACE TABLE {M} USING DELTA AS SELECT * FROM pg_ep_mapa')
spark.sql(f'CREATE OR REPLACE TABLE {E} USING DELTA AS SELECT * FROM pg_ep_resumo')
for tabela,visao in [(M,'pg_ep_mapa'),(E,'pg_ep_resumo')]:
    for x,y in [(tabela,visao),(visao,tabela)]:
        assert escalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0
    print(tabela,escalar(f'SELECT COUNT(*) FROM {tabela}'),'registros — conteúdo reconciliado')

# COMMAND ----------

assert escalar(f'SELECT COUNT(*) FROM {V}')==N_TENTATIVAS
assert escalar(f'SELECT COUNT(DISTINCT tentativa_id) FROM {V}')==N_TENTATIVAS
assert escalar(f'SELECT COUNT(*) FROM {M} m LEFT JOIN {V} v ON m.tentativa_id=v.tentativa_id WHERE v.tentativa_id IS NULL OR v.episodio_verdade_id IS NULL')==0

def consulta_avaliacao(mapa):
    return f'''WITH cruz AS (
      SELECT m.episodio_id,v.episodio_verdade_id,COUNT(*) n
      FROM {mapa} m JOIN {V} v ON m.tentativa_id=v.tentativa_id
      GROUP BY m.episodio_id,v.episodio_verdade_id
    ), estimado AS (SELECT episodio_id,SUM(n) n FROM cruz GROUP BY episodio_id),
    real AS (SELECT episodio_verdade_id,SUM(n) n FROM cruz GROUP BY episodio_verdade_id),
    tp AS (SELECT COALESCE(SUM(n*(n-1)/2),0) n FROM cruz),
    pe AS (SELECT COALESCE(SUM(n*(n-1)/2),0) n,COUNT(*) episodios FROM estimado),
    pr AS (SELECT COALESCE(SUM(n*(n-1)/2),0) n,COUNT(*) episodios FROM real),
    exatos AS (SELECT COUNT(*) n FROM cruz c JOIN estimado e ON c.episodio_id=e.episodio_id
      JOIN real r ON c.episodio_verdade_id=r.episodio_verdade_id WHERE c.n=e.n AND c.n=r.n)
    SELECT tp.n AS tp,pe.n-tp.n AS fp,pr.n-tp.n AS fn,pe.episodios AS episodios_estimados,
      pr.episodios AS episodios_verdadeiros,exatos.n AS episodios_exatos FROM tp CROSS JOIN pe CROSS JOIN pr CROSS JOIN exatos'''
metricas=[]
assert escalar(f'SELECT COUNT(DISTINCT episodio_verdade_id) FROM {V}')==158361
for h in (2,24,48):
    if h==JANELA: mapa=M
    else:
        mapa=f'pg_ep_sens_{h}'
        spark.sql(f'CREATE OR REPLACE TEMP VIEW {mapa} AS {consulta_vinculos(h)}')
    tp,fp,fn,ne,nv,exatos=map(int,spark.sql(consulta_avaliacao(mapa)).first())
    p=tp/(tp+fp) if tp+fp else 0.0
    r=tp/(tp+fn) if tp+fn else 0.0
    f1=2*p*r/(p+r) if p+r else 0.0
    metricas.append((h,tp,fp,fn,ne,nv,exatos,p,r,f1))
display(spark.createDataFrame(metricas,'janela_h LONG,tp LONG,fp LONG,fn LONG,episodios_estimados LONG,episodios_verdadeiros LONG,episodios_exatos LONG,precisao DOUBLE,recall DOUBLE,f1 DOUBLE'))
print('Regra principal: 48h, definida antes da avaliação. Sensibilidade não é validação externa.')

# COMMAND ----------

qindic=f'''SELECT motivo_inicial,motivo_investigavel,COUNT(*) AS episodios_recusados,
 SUM(janela_24h_completa) AS base_24h,
 SUM(CASE WHEN janela_24h_completa=1 THEN recuperou_24h ELSE 0 END) AS recuperados_24h,
 SUM(janela_7d_completa) AS base_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) AS recuperados_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) AS confirmados_7d,
 SUM(CASE WHEN janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) AS volume_sem_aprovacao_7d_centavos
 FROM {E} WHERE decisao_inicial='RECUSADA' GROUP BY motivo_inicial,motivo_investigavel ORDER BY episodios_recusados DESC'''
display(spark.sql(qindic))
display(spark.sql(f'''SELECT decisao_inicial,COUNT(*) AS episodios,SUM(qtd_tentativas) AS tentativas,
 SUM(valor_centavos) AS volume_episodios_centavos FROM {E} GROUP BY decisao_inicial ORDER BY episodios DESC'''))
print('Resultados retrospectivos sintéticos. Não representam receita perdida nem eficácia de campanha.')

# COMMAND ----------

assert len(resultados)==69 and all(x[-1]=='APROVADO' for x in resultados)
assert len(resultado)==12 and all(x[-1]=='APROVADO' for x in resultado)
assert len(metricas)==3
assert escalar(f'SELECT COUNT(*) FROM {M}')==N_TENTATIVAS
from pyspark.sql import functions as pf
schema_metricas='janela_h LONG,tp LONG,fp LONG,fn LONG,episodios_estimados LONG,episodios_verdadeiros LONG,episodios_exatos LONG,precisao DOUBLE,recall DOUBLE,f1 DOUBLE'
for nome,df in [('auditoria_episodios',spark.createDataFrame(resultado,'teste STRING, observado LONG, esperado LONG, status STRING')),
                ('metricas_episodios',spark.createDataFrame(metricas,schema_metricas))]:
    (df.withColumn('execucao_id',pf.lit(EXECUCAO)).withColumn('execucao_geracao_id',pf.lit(EXECUCAO_GERACAO))
       .withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.{nome}_{SUFIXO}'))
n_episodios=int(escalar(f'SELECT COUNT(*) FROM {E}'))
resumo_final=spark.sql(f"""SELECT COUNT(*) AS episodios_recusados,
 SUM(janela_7d_completa) AS base_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) AS recuperados_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) AS confirmados_7d,
 SUM(CASE WHEN janela_7d_completa=1 AND recuperou_7d=0 THEN valor_centavos ELSE 0 END) AS volume_sem_aprovacao_7d_centavos
 FROM {E} WHERE decisao_inicial='RECUSADA'""")
display(resumo_final)
display(spark.createDataFrame(metricas,schema_metricas))
# Aprovação estrutural, não aprovação de uso operacional ou garantia de eficácia.
spark.createDataFrame([(EXECUCAO,EXECUCAO_GERACAO,69,12,N_TENTATIVAS,n_episodios,'APROVADO_ESTRUTURAL')],
 'execucao_id STRING, execucao_geracao_id STRING, testes_silver LONG, testes_episodios LONG, tentativas LONG, episodios_estimados LONG, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.manifesto_silver_episodios_{SUFIXO}')
print(f'ESCALA 5000: APROVADO ESTRUTURAL | Silver: 69/69 | Episódios: 12/12 | Tentativas: {N_TENTATIVAS} | Episódios estimados: {n_episodios}')
print('Métricas de vínculo em dados sintéticos; não representam desempenho real. Não usar para decisões automatizadas.')