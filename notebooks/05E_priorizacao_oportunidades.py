# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'; G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
E=f'{S}.episodios_{U}'; R=f'{G}.resumo_executivo_{U}'; D=f'{G}.recuperacao_por_motivo_{U}'
FC=f'{G}.friccoes_motivo_canal_{U}'; B=f'{G}.base_coortes_{U}'
RUN=str(uuid4()); M=f'{C}.manifesto_priorizacao_{U}'
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1, f'Manifesto {n} ausente ou duplicado.'
    return rows[0]
s=manifesto('silver_episodios'); d=manifesto('diagnostico'); f=manifesto('friccoes'); g=manifesto('segmentacao'); h=manifesto('coortes')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.tabelas==5 and d.execucao_silver_id==s.execucao_id
assert f.status=='APROVADO' and f.testes==47 and f.tabelas==5 and f.execucao_diagnostico_id==d.execucao_id
assert g.status=='APROVADO' and g.testes==64 and g.tabelas==3 and g.execucao_friccoes_id==f.execucao_id
assert h.status=='APROVADO' and h.testes==31 and h.tabelas==3 and h.execucao_segmentacao_id==g.execucao_id
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_coortes_{U} WHERE execucao_id='{h.execucao_id}' AND status='APROVADO'")==31
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_coortes_{U}')==31
assert scalar(f'SELECT COUNT(*) FROM {E}')==158361 and scalar(f'SELECT COUNT(*) FROM {B}')==4996
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('COORTES ANTERIORES: 31/31 TESTES CONFIRMADOS')

# COMMAND ----------

regras=[
 ('R01','CARTAO_NAO_DESBLOQUEADO','ORIENTACAO_CRM','CRM e Produto Cartoes',
  'Orientar desbloqueio no fluxo oficial autenticado','Recuperacao financeira em 7d e recorrencia em 30d',
  'HIPOTESE_PILOTO','Validar estado, preferencia, seguranca e limite de contatos; sem desbloqueio automatico',1),
 ('R02','CARTAO_VENCIDO','ORIENTACAO_CRM','CRM e Produto Cartoes',
  'Orientar renovacao no fluxo oficial autenticado','Nova compra confirmada em 30d apos orientacao',
  'HIPOTESE_PILOTO','Validar vencimento, possibilidade de renovacao, preferencia e seguranca; sem solicitar dados sensiveis',0),
 ('R03','FALHA_OPERACIONAL','PRODUTO_OPERACOES','Pagamentos e Operacoes',
  'Investigar falhas por canal, horario e estabelecimento','Recusa tecnica por decisoes definidas e recuperacao em 7d',
  'FORA_PILOTO_CRM','Analisar causa e evidencias; nao incentivar novas tentativas indiscriminadas',1),
 ('R04','FALHA_AUTENTICACAO','PRODUTO_OPERACOES','Produto Pagamentos e Autenticacao',
  'Investigar etapas de autenticacao e mensagens da jornada','Incidencia de falha de autenticacao e confirmacao em 7d',
  'FORA_PILOTO_CRM','Preservar autenticacao e controles de risco; nao contornar verificacoes',1),
 ('R05','LIMITE_INSUFICIENTE','RESTRICAO_FINANCEIRA','Riscos e Atendimento',
  'Investigar clareza das informacoes sobre limite','Incidencia de restricao e reclamacoes em eventual teste',
  'BLOQUEADO_COMERCIAL','Sem aumento de limite, incentivo ao endividamento ou oferta automatica',1),
 ('R06','SUSPEITA_FRAUDE','SEGURANCA','Prevencao a Fraude',
  'Encaminhar para investigacao no fluxo oficial de seguranca','Monitorar alertas e perdas; nao flexibilizar controles',
  'BLOQUEADO_COMERCIAL','Exclusao de campanhas comerciais; nenhum contato comercial ou liberacao automatica',0),
 ('R07','BLOQUEIO_SEGURANCA','SEGURANCA','Prevencao a Fraude',
  'Encaminhar para revisao no fluxo oficial de seguranca','Monitorar alertas e perdas; nao flexibilizar controles',
  'BLOQUEADO_COMERCIAL','Exclusao de campanhas comerciais; nenhum desbloqueio ou liberacao automatica',0)
]
campos_regra=['regra_id','motivo_inicial','frente','responsavel_proposto','acao_proposta','indicador_proposto','tratamento_crm','restricao','investigavel_esperado']
# SELECT UNION ALL com valores fixos, sem interpolação de dados de usuário.
def literal(x): return str(x) if isinstance(x,int) else "'"+x.replace("'","''")+"'"
qr=' UNION ALL '.join('SELECT '+','.join(literal(x)+' AS '+k for k,x in zip(campos_regra,r)) for r in regras)
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_prio_regras AS {qr}')
# Indeterminadas não são recusas. Continuam separadas no diagnóstico 05A.
qbase=f'''SELECT e.episodio_id,e.cliente_id,e.canal,e.motivo_inicial,e.motivo_investigavel,
 e.janela_7d_completa,e.recuperou_7d,e.confirmou_7d,e.valor_centavos,r.frente
 FROM {E} e LEFT JOIN pg_prio_regras r ON e.motivo_inicial=r.motivo_inicial
 WHERE e.decisao_inicial='RECUSADA' '''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_prio_base AS {qbase}')

# COMMAND ----------

sem='janela_7d_completa=1 AND recuperou_7d=0'
inv=f'{sem} AND motivo_investigavel=1'
def agregado(dim):
    return f'''WITH ag AS (
 SELECT {dim},COUNT(*) episodios_recusados,COUNT(DISTINCT cliente_id) clientes_com_recusa,
 SUM(janela_7d_completa) base_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN recuperou_7d ELSE 0 END) recuperados_7d,
 SUM(CASE WHEN janela_7d_completa=1 THEN confirmou_7d ELSE 0 END) confirmados_7d,
 SUM(CASE WHEN {sem} THEN 1 ELSE 0 END) sem_aprovacao_7d,
 COUNT(DISTINCT CASE WHEN {sem} THEN cliente_id END) clientes_sem_aprovacao_7d,
 SUM(CASE WHEN {sem} THEN valor_centavos ELSE 0 END) volume_sem_aprovacao_7d_centavos,
 SUM(CASE WHEN {inv} THEN 1 ELSE 0 END) episodios_investigaveis,
 COUNT(DISTINCT CASE WHEN {inv} THEN cliente_id END) clientes_investigaveis,
 SUM(CASE WHEN {inv} THEN valor_centavos ELSE 0 END) volume_investigavel_centavos
 FROM pg_prio_base GROUP BY {dim})
 SELECT *,episodios_recusados-base_7d imaturos_7d,
 CAST(recuperados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_recuperacao_7d,
 CAST(confirmados_7d AS DOUBLE)/NULLIF(base_7d,0) taxa_confirmacao_7d,
 CAST(volume_sem_aprovacao_7d_centavos AS DOUBLE)/NULLIF(SUM(volume_sem_aprovacao_7d_centavos) OVER(),0) participacao_volume_sem_aprovacao,
 CAST(volume_investigavel_centavos AS DOUBLE)/NULLIF(SUM(volume_investigavel_centavos) OVER(),0) participacao_volume_investigavel
 FROM ag'''
for v,dim in [('pg_prio_motivo','motivo_inicial'),('pg_prio_canal','motivo_inicial,canal'),('pg_prio_frente','frente')]:
    spark.sql(f'CREATE OR REPLACE TEMP VIEW {v} AS {agregado(dim)}')
# Os 7d são o mesmo conceito de 05A. Vencimento não é investigável por essa definição.

# COMMAND ----------

qcarteira=f'''WITH co AS (
 SELECT motivo_inicial,COUNT(*) coorte_indices_recusa,SUM(janela_30d_completa) coorte_base_30d,
 COALESCE(SUM(recorrente_30d),0) coorte_recorrentes_30d
 FROM {B} WHERE decisao_indice='RECUSADA' GROUP BY motivo_inicial
), carteira AS (
 SELECT m.*,r.regra_id,r.frente,r.responsavel_proposto,r.acao_proposta,r.indicador_proposto,r.tratamento_crm,
 r.restricao,r.investigavel_esperado,
 COALESCE(c.coorte_indices_recusa,0) coorte_indices_recusa,
 COALESCE(c.coorte_base_30d,0) coorte_base_30d,COALESCE(c.coorte_recorrentes_30d,0) coorte_recorrentes_30d
 FROM pg_prio_motivo m JOIN pg_prio_regras r ON m.motivo_inicial=r.motivo_inicial
 LEFT JOIN co c ON m.motivo_inicial=c.motivo_inicial)
 SELECT *,CASE WHEN frente IN ('ORIENTACAO_CRM','PRODUTO_OPERACOES')
 THEN ROW_NUMBER() OVER(PARTITION BY frente ORDER BY volume_sem_aprovacao_7d_centavos DESC,clientes_sem_aprovacao_7d DESC,regra_id) END posicao_na_frente,
 CAST(coorte_recorrentes_30d AS DOUBLE)/NULLIF(coorte_base_30d,0) taxa_recorrencia_coorte_30d,
 CASE WHEN coorte_base_30d<30 THEN 1 ELSE 0 END coorte_base_reduzida,
 'DESCRITIVA_SINTETICA' nivel_evidencia,'PENDENTE_VALIDACAO' estimativa_esforco
 FROM carteira'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_prio_carteira AS {qcarteira}')

# COMMAND ----------

checks=[]
def teste(n,q,esp=0):
    obs=int(scalar(q)); esp=int(esp); checks.append((RUN,n,obs,esp,'APROVADO' if obs==esp else 'REPROVADO'))
V='pg_prio_carteira'; F='pg_prio_frente'; K='pg_prio_canal'
teste('regras_total','SELECT COUNT(*) FROM pg_prio_regras',7)
teste('regras_unicas','SELECT COUNT(*)-COUNT(DISTINCT motivo_inicial) FROM pg_prio_regras')
teste('regras_ids','SELECT COUNT(*)-COUNT(DISTINCT regra_id) FROM pg_prio_regras')
teste('origem_recusadas','SELECT COUNT(*) FROM pg_prio_base',19655)
teste('origem_chave','SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM pg_prio_base')
teste('motivos_mapeados','SELECT COUNT(*) FROM pg_prio_base WHERE frente IS NULL OR motivo_inicial IS NULL')
teste('classificacao_investigavel','''SELECT COUNT(*) FROM pg_prio_base a JOIN pg_prio_regras r ON a.motivo_inicial=r.motivo_inicial
 WHERE a.motivo_investigavel IS NULL OR a.motivo_investigavel<>r.investigavel_esperado''')
teste('carteira_total',f'SELECT COUNT(*) FROM {V}',7)
teste('carteira_chave',f'SELECT COUNT(*)-COUNT(DISTINCT motivo_inicial) FROM {V}')
teste('frentes_total',f'SELECT COUNT(*) FROM {F}',4)
teste('canal_total',f'SELECT COUNT(*) FROM {K}',14)
teste('canal_chave',f'SELECT COUNT(*) FROM (SELECT motivo_inicial,canal FROM {K} GROUP BY motivo_inicial,canal HAVING COUNT(*)>1) z')
# Reconciliação das medidas aditivas com 05A, por motivo e 05B por motivo/canal.
campos=['episodios_recusados','base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos','episodios_investigaveis','volume_investigavel_centavos']
for v in [V,K,F]:
    for campo in campos:
        anterior='recusados_inicio' if campo=='episodios_recusados' else campo
        teste(v+'_'+campo,f'SELECT SUM({campo}) FROM {v}',scalar(f'SELECT {anterior} FROM {R}'))
    teste(v+'_invariantes',f'''SELECT COUNT(*) FROM {v} WHERE episodios_recusados<>base_7d+imaturos_7d OR
    base_7d<>recuperados_7d+sem_aprovacao_7d OR confirmados_7d>recuperados_7d
    OR episodios_investigaveis>sem_aprovacao_7d OR volume_investigavel_centavos>volume_sem_aprovacao_7d_centavos
    OR clientes_com_recusa>episodios_recusados OR clientes_sem_aprovacao_7d>sem_aprovacao_7d
    OR clientes_sem_aprovacao_7d>clientes_com_recusa OR clientes_investigaveis>episodios_investigaveis
    OR clientes_investigaveis>clientes_sem_aprovacao_7d''')
    teste(v+'_taxas',f'''SELECT COUNT(*) FROM {v} WHERE (base_7d=0 AND (taxa_recuperacao_7d IS NOT NULL OR taxa_confirmacao_7d IS NOT NULL))
    OR (base_7d>0 AND (taxa_recuperacao_7d IS NULL OR taxa_confirmacao_7d IS NULL OR taxa_recuperacao_7d NOT BETWEEN 0 AND 1 OR taxa_confirmacao_7d NOT BETWEEN 0 AND 1))''')
cmp=' OR '.join(f'a.{x}<>b.{x}' for x in campos[:6])
# FULL OUTER JOIN garante verificar existência de todas as chaves, nos dois sentidos.
teste('motivo_05A',f'''SELECT COUNT(*) FROM {V} a FULL OUTER JOIN {D} b ON a.motivo_inicial=b.motivo_inicial
 WHERE a.motivo_inicial IS NULL OR b.motivo_inicial IS NULL OR {cmp} OR a.investigavel_esperado<>b.motivo_investigavel''')
teste('motivo_canal_05B',f'''SELECT COUNT(*) FROM {K} a FULL OUTER JOIN {FC} b ON a.motivo_inicial=b.motivo_inicial AND a.canal=b.canal
 WHERE a.motivo_inicial IS NULL OR b.motivo_inicial IS NULL OR {cmp}''')
# Alcance por frente não é a soma de alcances por motivo: deduplica clientes.
for v,dim in [(V,'motivo_inicial'),(F,'frente')]:
    teste(v+'_alcance_distinto',f'''WITH ag AS (
      SELECT {dim},COUNT(DISTINCT cliente_id) c,COUNT(DISTINCT CASE WHEN {sem} THEN cliente_id END) s,
      COUNT(DISTINCT CASE WHEN {inv} THEN cliente_id END) i FROM pg_prio_base GROUP BY {dim})
      SELECT COUNT(*) FROM {v} a JOIN ag b ON a.{dim}=b.{dim}
      WHERE a.clientes_com_recusa<>b.c OR a.clientes_sem_aprovacao_7d<>b.s OR a.clientes_investigaveis<>b.i''')
teste('coortes_indices',f'SELECT SUM(coorte_indices_recusa) FROM {V}',scalar(f"SELECT COUNT(*) FROM {B} WHERE decisao_indice='RECUSADA'"))
teste('coortes_maduros',f'SELECT SUM(coorte_base_30d) FROM {V}',scalar(f"SELECT SUM(janela_30d_completa) FROM {B} WHERE decisao_indice='RECUSADA'"))
teste('coortes_recorrentes',f'SELECT SUM(coorte_recorrentes_30d) FROM {V}',scalar(f"SELECT COALESCE(SUM(recorrente_30d),0) FROM {B} WHERE decisao_indice='RECUSADA'"))
teste('coortes_motivo',f'''WITH co AS (SELECT motivo_inicial,COUNT(*) n,SUM(janela_30d_completa) b,COALESCE(SUM(recorrente_30d),0) r
 FROM {B} WHERE decisao_indice='RECUSADA' GROUP BY motivo_inicial)
 SELECT COUNT(*) FROM {V} a LEFT JOIN co c ON a.motivo_inicial=c.motivo_inicial
 WHERE a.coorte_indices_recusa<>COALESCE(c.n,0) OR a.coorte_base_30d<>COALESCE(c.b,0) OR a.coorte_recorrentes_30d<>COALESCE(c.r,0)''')
teste('coortes_limites',f'''SELECT COUNT(*) FROM {V} WHERE coorte_recorrentes_30d>coorte_base_30d OR coorte_base_30d>coorte_indices_recusa
 OR (coorte_base_30d=0 AND taxa_recorrencia_coorte_30d IS NOT NULL)
 OR (coorte_base_30d>0 AND (taxa_recorrencia_coorte_30d IS NULL OR taxa_recorrencia_coorte_30d NOT BETWEEN 0 AND 1))
 OR coorte_base_reduzida<>CASE WHEN coorte_base_30d<30 THEN 1 ELSE 0 END''')
teste('hipoteses_piloto',f"SELECT COUNT(*) FROM {V} WHERE tratamento_crm='HIPOTESE_PILOTO'",2)
teste('crm_somente_orientacoes',f'''SELECT COUNT(*) FROM {V} WHERE
 (tratamento_crm='HIPOTESE_PILOTO' AND motivo_inicial NOT IN ('CARTAO_VENCIDO','CARTAO_NAO_DESBLOQUEADO'))
 OR (motivo_inicial IN ('CARTAO_VENCIDO','CARTAO_NAO_DESBLOQUEADO') AND (tratamento_crm<>'HIPOTESE_PILOTO' OR frente<>'ORIENTACAO_CRM'))''')
teste('bloqueios_comerciais',f'''SELECT COUNT(*) FROM {V} WHERE motivo_inicial IN ('SUSPEITA_FRAUDE','BLOQUEIO_SEGURANCA','LIMITE_INSUFICIENTE')
 AND (tratamento_crm<>'BLOQUEADO_COMERCIAL' OR posicao_na_frente IS NOT NULL)''')
teste('seguranca_nao_investigavel',f'''SELECT COUNT(*) FROM {V} WHERE motivo_inicial IN ('SUSPEITA_FRAUDE','BLOQUEIO_SEGURANCA')
 AND (frente<>'SEGURANCA' OR episodios_investigaveis<>0 OR volume_investigavel_centavos<>0)''')
teste('vencimento_sem_investigavel_7d',f"SELECT COUNT(*) FROM {V} WHERE motivo_inicial='CARTAO_VENCIDO' AND (episodios_investigaveis<>0 OR volume_investigavel_centavos<>0)")
teste('ranking_cobertura',f"SELECT COUNT(*) FROM {V} WHERE posicao_na_frente IS NOT NULL",4)
teste('ranking_ordem',f'''SELECT COUNT(*) FROM {V} a JOIN {V} b ON a.frente=b.frente
 WHERE a.posicao_na_frente IS NOT NULL AND b.posicao_na_frente IS NOT NULL AND a.posicao_na_frente<b.posicao_na_frente
 AND (a.volume_sem_aprovacao_7d_centavos<b.volume_sem_aprovacao_7d_centavos OR
 (a.volume_sem_aprovacao_7d_centavos=b.volume_sem_aprovacao_7d_centavos AND a.clientes_sem_aprovacao_7d<b.clientes_sem_aprovacao_7d) OR
 (a.volume_sem_aprovacao_7d_centavos=b.volume_sem_aprovacao_7d_centavos AND a.clientes_sem_aprovacao_7d=b.clientes_sem_aprovacao_7d AND a.regra_id>b.regra_id))''')
teste('ranking_unico',f'''SELECT COUNT(*) FROM (SELECT frente,posicao_na_frente FROM {V} WHERE posicao_na_frente IS NOT NULL
 GROUP BY frente,posicao_na_frente HAVING COUNT(*)>1) z''')
teste('restricoes_documentadas',f'''SELECT COUNT(*) FROM {V} WHERE regra_id IS NULL OR responsavel_proposto IS NULL OR acao_proposta IS NULL
 OR indicador_proposto IS NULL OR tratamento_crm IS NULL OR restricao IS NULL OR nivel_evidencia<>'DESCRITIVA_SINTETICA'
 OR estimativa_esforco<>'PENDENTE_VALIDACAO' ''')
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks), [x for x in checks if x[-1]!='APROVADO']
print(f'RECONCILIACOES PRIORIZACAO: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

views={'carteira_prioridades':'pg_prio_carteira','prioridades_motivo_canal':'pg_prio_canal','prioridades_frente':'pg_prio_frente'}
for nome,v in views.items():
    dest=f'{G}.{nome}_{U}'
    spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {v}')
    for x,y in [(dest,v),(v,dest)]:
        assert scalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0, dest
    print(dest,scalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_coortes_id',pf.lit(h.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_priorizacao_{U}')
spark.createDataFrame([(RUN,h.execucao_id,len(checks),len(views),'APROVADO')], 'execucao_id STRING, execucao_coortes_id STRING, testes LONG, tabelas LONG, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO'")==1
display(spark.sql(f'''SELECT frente,regra_id,posicao_na_frente,motivo_inicial,clientes_sem_aprovacao_7d,
 sem_aprovacao_7d,volume_sem_aprovacao_7d_centavos/100.0 AS volume_sem_aprovacao_brl,
 volume_investigavel_centavos/100.0 AS volume_investigavel_brl,
 ROUND(100*taxa_recuperacao_7d,2) recuperacao_pct,
 coorte_base_30d,ROUND(100*taxa_recorrencia_coorte_30d,2) recorrencia_coorte_pct,coorte_base_reduzida,
 tratamento_crm,acao_proposta,restricao
 FROM {G}.carteira_prioridades_{U} ORDER BY frente,posicao_na_frente,regra_id'''))
display(spark.sql(f'''SELECT frente,episodios_recusados,base_7d,sem_aprovacao_7d,clientes_sem_aprovacao_7d,
 volume_sem_aprovacao_7d_centavos/100.0 volume_sem_aprovacao_brl,
 ROUND(100*participacao_volume_sem_aprovacao,2) participacao_volume_pct,
 volume_investigavel_centavos/100.0 volume_investigavel_brl
 FROM {G}.prioridades_frente_{U} ORDER BY volume_sem_aprovacao_7d_centavos DESC'''))
display(spark.sql(f'''SELECT motivo_inicial,canal,episodios_recusados,clientes_sem_aprovacao_7d,
 sem_aprovacao_7d,volume_sem_aprovacao_7d_centavos/100.0 volume_sem_aprovacao_brl,
 ROUND(100*taxa_recuperacao_7d,2) recuperacao_pct FROM {G}.prioridades_motivo_canal_{U}
 ORDER BY motivo_inicial,volume_sem_aprovacao_7d_centavos DESC'''))
print('Carteira de investigacao em dados sinteticos: volumes nao sao receita, clientes distintos nao sao aditivos, posicao nao e ROI. Hipotese de piloto nao e elegibilidade CRM. Sem causalidade.')
print(f'PRIORIZACAO GOLD: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)} | Regras: 7')