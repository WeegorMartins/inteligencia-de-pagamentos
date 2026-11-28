# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from datetime import datetime, timedelta
from collections import defaultdict, Counter
from math import comb
spark.conf.set('spark.sql.session.timeZone','UTC')
A='pg_stress_autorizacoes'
MOTIVOS="'FALHA_OPERACIONAL','FALHA_AUTENTICACAO','LIMITE_INSUFICIENTE','CARTAO_NAO_DESBLOQUEADO'"
# Cada linha: hora relativa, decisão, motivo, episódio verdadeiro, canal, valor em centavos.
R='RECUSADA'; P='APROVADA'; I='INDETERMINADA'; O='FALHA_OPERACIONAL'
# Os casos são construídos para testar limitações; não estimam frequência real de erros.
casos={
 '01_recuperacao_legitima':[(0,R,O,'A','ONLINE',10000),(30,R,O,'A','ONLINE',10000),(31,P,None,'A','ONLINE',10000)],
 '02_compras_distintas_iguais':[(0,R,O,'A','ONLINE',10000),(1,P,None,'B','ONLINE',10000)],
 '03_mudanca_canal':[(0,R,O,'A','ONLINE',10000),(1,P,None,'A','PRESENCIAL',10000)],
 '04_mudanca_valor':[(0,R,O,'A','ONLINE',10000),(1,P,None,'A','ONLINE',10100)],
 '05_retentativa_tardia':[(0,R,O,'A','ONLINE',10000),(60,P,None,'A','ONLINE',10000)],
 '06_aprovacao_separa_compras':[(0,P,None,'A','ONLINE',10000),(1,P,None,'B','ONLINE',10000)],
 '07_empate_temporal':[(0,R,O,'A','ONLINE',10000),(0,P,None,'A','ONLINE',10000)],
 '08_encadeamento_80h':[(0,R,O,'A','ONLINE',10000),(40,R,O,'B','ONLINE',10000),(80,P,None,'C','ONLINE',10000)],
 '09_bloqueio_seguranca':[(0,R,'BLOQUEIO_SEGURANCA','A','ONLINE',10000),(1,P,None,'B','ONLINE',10000)],
 '10_indeterminada':[(0,I,None,'A','ONLINE',10000),(1,P,None,'A','ONLINE',10000)],
}
linhas=[]; verdade=[]; origem=datetime(2025,6,1)
for caso,eventos in casos.items():
    for j,(h,d,m,e,canal,valor) in enumerate(eventos,1):
        tid=f'{caso}_{j:02d}'
        linhas.append((tid,caso,'LOJA_TESTE',valor,'BRL',canal,(origem+timedelta(hours=h)).isoformat(sep=' '),d,m))
        verdade.append((tid,caso,f'{caso}_{e}'))
assert len(linhas)==22 and len({x[0] for x in linhas})==22
# A entrada observável não contém o identificador verdadeiro.
spark.createDataFrame(linhas,'tentativa_id STRING, cartao_id STRING, estabelecimento_id STRING, valor_centavos LONG, moeda STRING, canal STRING, evento_texto STRING, decisao STRING, motivo_recusa STRING').createOrReplaceTempView('pg_stress_entrada')
spark.sql('''CREATE OR REPLACE TEMP VIEW pg_stress_autorizacoes AS
SELECT tentativa_id,cartao_id,estabelecimento_id,valor_centavos,moeda,canal,CAST(evento_texto AS TIMESTAMP) evento_em,decisao,motivo_recusa FROM pg_stress_entrada''')
print('Cenários:',len(casos),'| Tentativas:',len(linhas),'| Nenhuma tabela persistente alterada.')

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

mapas={h:[(r.tentativa_id,r.episodio_id) for r in spark.sql(consulta_vinculos(h)).select('tentativa_id','episodio_id').collect()] for h in (2,24,48)}
assert all(len(m)==len(linhas) and {x[0] for x in m}=={x[0] for x in linhas} for m in mapas.values())
print('Mapas estimados congelados; verdade ainda não utilizada no agrupamento.')

# COMMAND ----------

verdade_map={tid:(caso,ep) for tid,caso,ep in verdade}
def avaliar(mapa):
    pred=dict(mapa); por_caso=defaultdict(list)
    for tid,(caso,ep) in verdade_map.items(): por_caso[caso].append(tid)
    saida=[]
    for caso,ids in sorted(por_caso.items()):
        tp=fp=fn=0
        for i,a in enumerate(ids):
            for b in ids[i+1:]:
                real=verdade_map[a][1]==verdade_map[b][1]
                estimado=pred[a]==pred[b]
                tp+=int(real and estimado); fp+=int(estimado and not real); fn+=int(real and not estimado)
        saida.append((caso,tp,fp,fn,len({pred[x] for x in ids}),len({verdade_map[x][1] for x in ids})))
    return saida

def resumo(h,rows):
    tp,fp,fn=(sum(r[i] for r in rows) for i in (1,2,3))
    p=tp/(tp+fp) if tp+fp else 0.0
    r=tp/(tp+fn) if tp+fn else 0.0
    f=2*tp/(2*tp+fp+fn) if 2*tp+fp+fn else 0.0
    return (h,tp,fp,fn,p,r,f)

por_janela={h:avaliar(m) for h,m in mapas.items()}
resultados=[resumo(h,rows) for h,rows in sorted(por_janela.items())]
display(spark.createDataFrame(resultados,'janela_h LONG, tp LONG, fp LONG, fn LONG, precisao DOUBLE, recall DOUBLE, f1 DOUBLE'))
display(spark.createDataFrame(por_janela[48],'cenario STRING, tp LONG, fp LONG, fn LONG, episodios_estimados LONG, episodios_verdadeiros LONG'))

# COMMAND ----------

esperado={
 '01_recuperacao_legitima':(3,0,0), '02_compras_distintas_iguais':(0,1,0),
 '03_mudanca_canal':(0,0,1), '04_mudanca_valor':(0,0,1),
 '05_retentativa_tardia':(0,0,1), '06_aprovacao_separa_compras':(0,0,0),
 '07_empate_temporal':(0,0,1), '08_encadeamento_80h':(0,3,0),
 '09_bloqueio_seguranca':(0,0,0), '10_indeterminada':(0,0,1),
}
checks=[(r[0],str(tuple(r[1:4])),str(esperado[r[0]]),'APROVADO' if tuple(r[1:4])==esperado[r[0]] else 'REPROVADO') for r in por_janela[48]]
display(spark.createDataFrame(checks,'cenario STRING, observado_tp_fp_fn STRING, esperado_tp_fp_fn STRING, status STRING'))
assert len(checks)==10 and all(x[-1]=='APROVADO' for x in checks)
assert resultados[-1][:4]==(48,3,4,5)
print('TESTE DE ROBUSTEZ: 10/10 COMPORTAMENTOS ESPERADOS REPRODUZIDOS')
print('A regra de 48h tem limitações conhecidas; não representa desempenho real nem elegibilidade de CRM.')