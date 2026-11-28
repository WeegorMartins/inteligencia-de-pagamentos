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
esperados = dict(zip(chaves, [1000,1200,2433,2260,33942,28672]))
campos_auth = 'tentativa_id, cartao_id, estabelecimento_id, evento_em, valor_centavos, moeda, canal, decisao, motivo_recusa'
b = {n:f'{B}.{n}_piloto' for n in chaves}
s = {n:f'{S}.{n}_piloto' for n in chaves}
resultados = []
def testar(nome, consulta, esperado=0):
    observado = int(spark.sql(consulta).first()[0])
    resultados.append((EXECUCAO,nome,observado,esperado,'APROVADO' if observado==esperado else 'REPROVADO'))
    print(f'{nome}: {observado} | esperado: {esperado} | {resultados[-1][-1]}')
def gravar_auditoria():
    if resultados:
        from pyspark.sql import functions as F
        df = spark.createDataFrame(resultados, 'execucao_id STRING, teste_id STRING, observado LONG, esperado LONG, status STRING')
        df.withColumn('executado_em',F.current_timestamp()).write.format('delta').mode('append').saveAsTable(f'{C}.resultados_qualidade_piloto')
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
testar('tentativas_logicas',f'SELECT COUNT(DISTINCT tentativa_id) FROM {a}',33540)
testar('retransmissoes',f'SELECT COUNT(*)-COUNT(DISTINCT tentativa_id) FROM {a}',402)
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
    esperado = 33540 if n=='autorizacoes' else esperados[n]
    testar(f'silver_{n}_total',f'SELECT COUNT(*) FROM {s[n]}',esperado)
    testar(f'silver_{n}_chave',f'SELECT COUNT(*)-COUNT(DISTINCT {chave}) FROM {s[n]}')
    for lado,orig,dest in [('ida',v[n],s[n]),('volta',s[n],v[n])]:
        testar(f'silver_{n}_conteudo_{lado}',f'SELECT COUNT(*) FROM (SELECT * FROM {orig} EXCEPT ALL SELECT * FROM {dest}) x')
sa=s['autorizacoes']; sf=s['eventos_financeiros']
testar('silver_linhas_brutas_reconciliadas',f'SELECT SUM(qtd_registros_brutos) FROM {sa}',33942)
testar('silver_retransmissoes',f'SELECT SUM(qtd_retransmissoes) FROM {sa}',402)
for decisao,n in [('APROVADA',28716),('RECUSADA',4549),('INDETERMINADA',275)]:
    testar(f'decisao_{decisao}',f"SELECT COUNT(*) FROM {sa} WHERE decisao='{decisao}'",n)
for tipo,n in [('CONFIRMACAO',27907),('REVERSAO',714),('PERDA',51)]:
    testar(f'financeiro_{tipo}',f"SELECT COUNT(*) FROM {sf} WHERE tipo='{tipo}'",n)
gravar_auditoria()
resumo=spark.createDataFrame(resultados,'execucao_id STRING, teste_id STRING, observado LONG, esperado LONG, status STRING')
display(resumo.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in resultados),'Validação Silver reprovada; não prossiga.'
print(f'VALIDACAO SILVER PILOTO: APROVADO | Testes: {len(resultados)} | Execução: {EXECUCAO}')

# COMMAND ----------

display(spark.sql(f'''SELECT decisao, motivo_recusa, COUNT(*) AS tentativas,
 SUM(valor_centavos) AS volume_tentativas_centavos FROM {sa}
 GROUP BY decisao,motivo_recusa ORDER BY tentativas DESC'''))
display(spark.sql(f'''SELECT tipo,COUNT(*) AS eventos,SUM(valor_centavos) AS volume_centavos,
 SUM(receita_centavos) AS receita_centavos,SUM(custo_centavos) AS custo_centavos,SUM(perda_centavos) AS perda_centavos,
 SUM(receita_centavos-custo_centavos-perda_centavos) AS contribuicao_centavos
 FROM {sf} GROUP BY tipo ORDER BY tipo'''))