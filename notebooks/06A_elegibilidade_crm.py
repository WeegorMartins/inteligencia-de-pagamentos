# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
S='workspace.pagamentos_silver'; G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
E=f'{S}.episodios_{U}'; A=f'{S}.autorizacoes_{U}'; K=f'{S}.cartoes_{U}'
H=f'{S}.estados_cartao_{U}'; R=f'{S}.eventos_relacionamento_{U}'; L=f'{S}.clientes_{U}'
P=f'{G}.carteira_prioridades_{U}'
INICIO='2025-02-01 00:00:00'; CORTE='2026-01-01 00:00:00'; JANELA=30*86400
RUN=str(uuid4()); POLITICA='CRM_SINTETICO_V1'; M=f'{C}.manifesto_elegibilidade_{U}'
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1, f'Manifesto {n} ausente ou duplicado.'
    return rows[0]
s=manifesto('silver_episodios'); d=manifesto('diagnostico'); f=manifesto('friccoes')
g=manifesto('segmentacao'); h=manifesto('coortes'); p=manifesto('priorizacao')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert d.status=='APROVADO' and d.testes==34 and d.execucao_silver_id==s.execucao_id
assert f.status=='APROVADO' and f.testes==47 and f.execucao_diagnostico_id==d.execucao_id
assert g.status=='APROVADO' and g.testes==64 and g.execucao_friccoes_id==f.execucao_id
assert h.status=='APROVADO' and h.testes==31 and h.execucao_segmentacao_id==g.execucao_id
assert p.status=='APROVADO' and p.testes==60 and p.tabelas==3 and p.execucao_coortes_id==h.execucao_id
assert scalar(f"SELECT COUNT(*) FROM {C}.auditoria_priorizacao_{U} WHERE execucao_id='{p.execucao_id}' AND status='APROVADO'")==60
assert scalar(f'SELECT COUNT(*) FROM {C}.auditoria_priorizacao_{U}')==60
assert scalar(f'SELECT COUNT(*) FROM {E}')==158361 and scalar(f'SELECT COUNT(*) FROM {A}')==164279
assert scalar(f'SELECT COUNT(*) FROM {L}')==5000 and scalar(f'SELECT COUNT(*) FROM {K}')==6000
assert scalar(f'SELECT COUNT(*) FROM {P}')==7
assert scalar(f"SELECT COUNT(*) FROM {P} WHERE tratamento_crm='HIPOTESE_PILOTO' AND motivo_inicial IN ('CARTAO_NAO_DESBLOQUEADO','CARTAO_VENCIDO')")==2
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('PRIORIZACAO ANTERIOR: 60/60 TESTES CONFIRMADOS')

# COMMAND ----------

qorigem=f'''SELECT e.episodio_id,e.cliente_id,e.cartao_id,e.inicio_em AS indice_em,e.decisao_inicial,e.motivo_inicial,
 e.canal AS canal_episodio,e.valor_centavos,p.regra_id
 FROM {E} e LEFT JOIN {P} p ON e.motivo_inicial=p.motivo_inicial
 WHERE e.decisao_inicial IN ('RECUSADA','INDETERMINADA')'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_origem AS {qorigem}')
spark.sql("""CREATE OR REPLACE TEMP VIEW pg_crm_candidatos AS SELECT * FROM pg_crm_origem
 WHERE decisao_inicial='RECUSADA' AND motivo_inicial IN ('CARTAO_NAO_DESBLOQUEADO','CARTAO_VENCIDO')""")

# COMMAND ----------

qestado=f'''WITH hist AS (
 SELECT i.episodio_id,i.cartao_id AS cartao_indice,k.cartao_id,h.estado,h.evento_em,
 ROW_NUMBER() OVER(PARTITION BY i.episodio_id,k.cartao_id ORDER BY h.evento_em DESC,h.evento_estado_id DESC) rn
 FROM pg_crm_candidatos i JOIN {K} k ON i.cliente_id=k.cliente_id AND k.emitido_em<=i.indice_em
 LEFT JOIN {H} h ON h.cartao_id=k.cartao_id AND h.evento_em<=i.indice_em
), ultimo AS (SELECT * FROM hist WHERE rn=1)
 SELECT episodio_id,COUNT(*) cartoes_emitidos_ate_indice,
 SUM(CASE WHEN estado IS NULL THEN 1 ELSE 0 END) cartoes_estado_ausente,
 SUM(CASE WHEN estado='BLOQUEADO_SEGURANCA' THEN 1 ELSE 0 END) cartoes_bloqueados,
 MAX(CASE WHEN cartao_id=cartao_indice THEN estado END) estado_cartao_indice,
 MAX(CASE WHEN cartao_id=cartao_indice THEN evento_em END) estado_em
 FROM ultimo GROUP BY episodio_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_estado AS {qestado}')
# Preferência registrada NÃO substitui base legal, prova de entregabilidade ou cadastro de contatos.
qpref=f'''WITH hist AS (
 SELECT i.episodio_id,r.canal,r.permitido,r.evento_em,
 ROW_NUMBER() OVER(PARTITION BY i.episodio_id,r.canal ORDER BY r.evento_em DESC,r.evento_relacionamento_id DESC) rn
 FROM pg_crm_candidatos i JOIN {R} r ON i.cliente_id=r.cliente_id AND r.evento_em<=i.indice_em
 WHERE r.tipo='PREFERENCIA' AND r.canal IN ('APP','EMAIL'))
 SELECT episodio_id,
 MAX(CASE WHEN canal='APP' THEN CASE WHEN permitido THEN 1 WHEN permitido=false THEN 0 END END) app_permitido,
 MAX(CASE WHEN canal='EMAIL' THEN CASE WHEN permitido THEN 1 WHEN permitido=false THEN 0 END END) email_permitido,
 MAX(CASE WHEN canal='APP' THEN evento_em END) app_preferencia_em,
 MAX(CASE WHEN canal='EMAIL' THEN evento_em END) email_preferencia_em
 FROM hist WHERE rn=1 GROUP BY episodio_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_pref AS {qpref}')
# Sinal de segurança em QUALQUER cartão do cliente no intervalo [t0-30d,t0].
# Inclui simultâneos para suprimir conservadoramente; não usa desfecho do episódio ou alertas futuros.
qseg=f'''SELECT i.episodio_id,COUNT(a.tentativa_id) sinais_seguranca_30d,
 MAX(a.evento_em) ultimo_sinal_seguranca_em
 FROM pg_crm_candidatos i JOIN {K} k ON i.cliente_id=k.cliente_id AND k.emitido_em<=i.indice_em
 JOIN {A} a ON a.cartao_id=k.cartao_id AND a.evento_em<=i.indice_em
 AND unix_timestamp(a.evento_em)>=unix_timestamp(i.indice_em)-{JANELA}
 WHERE a.decisao='RECUSADA' AND a.motivo_recusa IN ('SUSPEITA_FRAUDE','BLOQUEIO_SEGURANCA')
 GROUP BY i.episodio_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_seguranca AS {qseg}')

# COMMAND ----------

qclass=f'''WITH evid AS (
 SELECT i.*,h.cartoes_emitidos_ate_indice,h.cartoes_estado_ausente,h.cartoes_bloqueados,
 h.estado_cartao_indice,h.estado_em,r.app_permitido,r.email_permitido,r.app_preferencia_em,r.email_preferencia_em,
 CASE WHEN i.motivo_inicial IN ('CARTAO_NAO_DESBLOQUEADO','CARTAO_VENCIDO') AND i.decisao_inicial='RECUSADA'
 THEN COALESCE(z.sinais_seguranca_30d,0) END sinais_seguranca_30d,z.ultimo_sinal_seguranca_em
 FROM pg_crm_origem i LEFT JOIN pg_crm_estado h ON i.episodio_id=h.episodio_id
 LEFT JOIN pg_crm_pref r ON i.episodio_id=r.episodio_id LEFT JOIN pg_crm_seguranca z ON i.episodio_id=z.episodio_id
), motivos AS (
 SELECT *,CASE
 WHEN decisao_inicial='INDETERMINADA' THEN '01_INDETERMINADA'
 WHEN motivo_inicial IN ('SUSPEITA_FRAUDE','BLOQUEIO_SEGURANCA') THEN '02_MOTIVO_SEGURANCA'
 WHEN motivo_inicial='LIMITE_INSUFICIENTE' THEN '03_RESTRICAO_FINANCEIRA'
 WHEN motivo_inicial IN ('FALHA_OPERACIONAL','FALHA_AUTENTICACAO') THEN '04_PRODUTO_OPERACOES'
 WHEN motivo_inicial IS NULL OR motivo_inicial NOT IN ('CARTAO_NAO_DESBLOQUEADO','CARTAO_VENCIDO') THEN '05_FORA_ESCOPO'
 WHEN COALESCE(cartoes_bloqueados,0)>0 OR COALESCE(sinais_seguranca_30d,0)>0 THEN '06_SEGURANCA_CLIENTE'
 WHEN indice_em<'{INICIO}' THEN '07_HISTORICO_INCOMPLETO'
 WHEN cartoes_emitidos_ate_indice IS NULL OR cartoes_estado_ausente IS NULL OR cartoes_estado_ausente>0
 OR estado_cartao_indice IS NULL OR estado_em IS NULL
 OR (motivo_inicial='CARTAO_NAO_DESBLOQUEADO' AND estado_cartao_indice<>'NAO_DESBLOQUEADO')
 OR (motivo_inicial='CARTAO_VENCIDO' AND estado_cartao_indice<>'VENCIDO') THEN '08_ESTADO_NAO_VERIFICADO'
 WHEN COALESCE(app_permitido,0)=0 AND COALESCE(email_permitido,0)=0 THEN '09_SEM_PREFERENCIA_PERMITIDA'
 WHEN motivo_inicial='CARTAO_VENCIDO' THEN '10_RENOVACAO_NAO_VALIDADA'
 ELSE '11_ELEGIVEL_SIMULACAO' END status_elegibilidade
 FROM evid)
 SELECT *,
 CASE WHEN status_elegibilidade='11_ELEGIVEL_SIMULACAO' THEN 1 ELSE 0 END elegivel_simulacao,
 CASE WHEN status_elegibilidade='11_ELEGIVEL_SIMULACAO' THEN 'ORIENTAR_DESBLOQUEIO_FLUXO_OFICIAL' END acao_simulada,
 CASE WHEN status_elegibilidade='11_ELEGIVEL_SIMULACAO' THEN CASE WHEN app_permitido=1 THEN 'APP' WHEN email_permitido=1 THEN 'EMAIL' END END canal_crm_simulado,
 '{POLITICA}' politica_versao
 FROM motivos'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_class AS {qclass}')

# COMMAND ----------

qi=f'''WITH ord AS (
 SELECT *,ROW_NUMBER() OVER(PARTITION BY cliente_id ORDER BY indice_em,episodio_id) rn
 FROM pg_crm_class WHERE elegivel_simulacao=1
), selecionado AS (
 SELECT episodio_id,cliente_id,cartao_id,indice_em,motivo_inicial,regra_id,canal_episodio,valor_centavos,
 estado_cartao_indice,estado_em,app_permitido,email_permitido,app_preferencia_em,email_preferencia_em,
 cartoes_emitidos_ate_indice,cartoes_bloqueados,sinais_seguranca_30d,acao_simulada,canal_crm_simulado,politica_versao,
 CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(indice_em)>604800 THEN 1 ELSE 0 END janela_7d_completa,
 CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(indice_em)>{JANELA} THEN 1 ELSE 0 END janela_30d_completa
 FROM ord WHERE rn=1
), hist AS (
 SELECT i.episodio_id,COUNT(e.episodio_id) confirmacoes_antes_30d
 FROM selecionado i LEFT JOIN {E} e ON e.cliente_id=i.cliente_id AND e.episodio_id<>i.episodio_id
 AND e.confirmacao_em<i.indice_em AND unix_timestamp(e.confirmacao_em)>=unix_timestamp(i.indice_em)-{JANELA}
 GROUP BY i.episodio_id)
 SELECT i.*,h.confirmacoes_antes_30d,
 CASE WHEN h.confirmacoes_antes_30d=0 THEN 'SEM_CONFIRMACAO_ANTERIOR' ELSE 'COM_CONFIRMACAO_ANTERIOR' END faixa_uso_anterior
 FROM selecionado i JOIN hist h ON i.episodio_id=h.episodio_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_indices AS {qi}')
qfinal='''SELECT c.*,CASE WHEN i.episodio_id IS NOT NULL THEN 1 ELSE 0 END indice_selecionado,
 CASE WHEN i.episodio_id IS NOT NULL AND i.janela_30d_completa=1 THEN 1 ELSE 0 END base_piloto_30d
 FROM pg_crm_class c LEFT JOIN pg_crm_indices i ON c.episodio_id=i.episodio_id'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_final AS {qfinal}')
qres='''SELECT decisao_inicial,COALESCE(motivo_inicial,'SEM_MOTIVO_DEFINIDO') motivo, status_elegibilidade,
 COUNT(*) episodios,COUNT(DISTINCT cliente_id) clientes_distintos,SUM(elegivel_simulacao) episodios_elegiveis,
 SUM(indice_selecionado) indices_selecionados,SUM(base_piloto_30d) indices_maduros_30d,
 SUM(valor_centavos) valor_solicitado_centavos
 FROM pg_crm_final GROUP BY decisao_inicial,COALESCE(motivo_inicial,'SEM_MOTIVO_DEFINIDO'),status_elegibilidade'''
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_resumo AS {qres}')

# COMMAND ----------

checks=[]
def teste(n,q,esp=0):
    obs=int(scalar(q)); esp=int(esp); checks.append((RUN,n,obs,esp,'APROVADO' if obs==esp else 'REPROVADO'))
V='pg_crm_final'; I='pg_crm_indices'; Z='pg_crm_resumo'; X='pg_crm_candidatos'
teste('origem_total',f'SELECT COUNT(*) FROM {V}',20801)
teste('recusas',f"SELECT COUNT(*) FROM {V} WHERE decisao_inicial='RECUSADA'",19655)
teste('indeterminadas',f"SELECT COUNT(*) FROM {V} WHERE decisao_inicial='INDETERMINADA'",1146)
teste('origem_chave',f'SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM {V}')
teste('origem_cliente',f'SELECT COUNT(*) FROM {V} i LEFT JOIN {L} c ON i.cliente_id=c.cliente_id WHERE c.cliente_id IS NULL')
teste('origem_primeira_tentativa',f'''SELECT COUNT(*) FROM {V} i LEFT JOIN {A} a ON i.episodio_id=a.tentativa_id
 WHERE a.tentativa_id IS NULL OR i.cartao_id<>a.cartao_id OR i.indice_em<>a.evento_em OR i.decisao_inicial<>a.decisao
 OR i.canal_episodio<>a.canal OR i.valor_centavos<>a.valor_centavos OR NOT(i.motivo_inicial <=> a.motivo_recusa)''')
teste('origem_regra',f"SELECT COUNT(*) FROM {V} WHERE decisao_inicial='RECUSADA' AND regra_id IS NULL")
teste('candidatos',f'SELECT COUNT(*) FROM {X}',7965)
teste('estado_candidatos',f'SELECT COUNT(*) FROM pg_crm_estado',scalar(f'SELECT COUNT(*) FROM {X}'))
teste('preferencias_candidatos',f'SELECT COUNT(*) FROM pg_crm_pref',scalar(f'SELECT COUNT(*) FROM {X}'))
teste('sem_estado_inconsistente',f"""SELECT COUNT(*) FROM {X} i JOIN pg_crm_estado h ON i.episodio_id=h.episodio_id
 WHERE h.cartoes_estado_ausente<>0 OR h.estado_cartao_indice IS NULL OR h.estado_em IS NULL OR h.cartoes_emitidos_ate_indice<=0
 OR (i.motivo_inicial='CARTAO_NAO_DESBLOQUEADO' AND h.estado_cartao_indice<>'NAO_DESBLOQUEADO')
 OR (i.motivo_inicial='CARTAO_VENCIDO' AND h.estado_cartao_indice<>'VENCIDO')""")
teste('estado_sem_futuro',f'SELECT COUNT(*) FROM {V} WHERE estado_em>indice_em')
teste('preferencia_sem_futuro',f'SELECT COUNT(*) FROM {V} WHERE app_preferencia_em>indice_em OR email_preferencia_em>indice_em')
teste('sinal_sem_futuro',f'SELECT COUNT(*) FROM {V} WHERE ultimo_sinal_seguranca_em>indice_em OR unix_timestamp(ultimo_sinal_seguranca_em)<unix_timestamp(indice_em)-{JANELA}')
# Confere estado do cartão índice contra qualquer estado mais recente vigente.
teste('estado_mais_recente',f'''SELECT COUNT(*) FROM {V} i JOIN {H} h ON i.cartao_id=h.cartao_id
 WHERE i.estado_em IS NOT NULL AND h.evento_em<=i.indice_em AND h.evento_em>i.estado_em''')
for canal,ts in [('APP','app_preferencia_em'),('EMAIL','email_preferencia_em')]:
    teste('preferencia_mais_recente_'+canal,f'''SELECT COUNT(*) FROM {V} i JOIN {R} r ON i.cliente_id=r.cliente_id
    WHERE r.tipo='PREFERENCIA' AND r.canal='{canal}' AND i.{ts} IS NOT NULL AND r.evento_em<=i.indice_em AND r.evento_em>i.{ts}''')
teste('sinais_reconciliados',f'''WITH ag AS (
 SELECT i.episodio_id,COUNT(a.tentativa_id) n FROM {X} i JOIN {K} k ON i.cliente_id=k.cliente_id AND k.emitido_em<=i.indice_em
 LEFT JOIN {A} a ON a.cartao_id=k.cartao_id AND a.evento_em<=i.indice_em AND unix_timestamp(a.evento_em)>=unix_timestamp(i.indice_em)-{JANELA}
 AND a.decisao='RECUSADA' AND a.motivo_recusa IN ('SUSPEITA_FRAUDE','BLOQUEIO_SEGURANCA')
 GROUP BY i.episodio_id)
 SELECT COUNT(*) FROM {V} i JOIN ag b ON i.episodio_id=b.episodio_id WHERE i.sinais_seguranca_30d<>b.n''')
teste('status_definido',f"SELECT COUNT(*) FROM {V} WHERE status_elegibilidade IS NULL OR status_elegibilidade='05_FORA_ESCOPO'")
teste('flag_consistente',f"""SELECT COUNT(*) FROM {V} WHERE elegivel_simulacao<>CASE WHEN status_elegibilidade='11_ELEGIVEL_SIMULACAO' THEN 1 ELSE 0 END""")
teste('indeterminadas_excluidas',f"SELECT COUNT(*) FROM {V} WHERE decisao_inicial='INDETERMINADA' AND (elegivel_simulacao<>0 OR status_elegibilidade<>'01_INDETERMINADA')")
teste('seguranca_direta_excluida',f"SELECT COUNT(*) FROM {V} WHERE motivo_inicial IN ('SUSPEITA_FRAUDE','BLOQUEIO_SEGURANCA') AND (elegivel_simulacao<>0 OR status_elegibilidade<>'02_MOTIVO_SEGURANCA')")
teste('financeiro_excluido',f"SELECT COUNT(*) FROM {V} WHERE motivo_inicial='LIMITE_INSUFICIENTE' AND (elegivel_simulacao<>0 OR status_elegibilidade<>'03_RESTRICAO_FINANCEIRA')")
teste('operacoes_excluidas',f"SELECT COUNT(*) FROM {V} WHERE motivo_inicial IN ('FALHA_OPERACIONAL','FALHA_AUTENTICACAO') AND (elegivel_simulacao<>0 OR status_elegibilidade<>'04_PRODUTO_OPERACOES')")
teste('renovacao_nao_validada',f"SELECT COUNT(*) FROM {V} WHERE motivo_inicial='CARTAO_VENCIDO' AND elegivel_simulacao<>0")
teste('bloqueio_cliente_excluido',f'SELECT COUNT(*) FROM {V} WHERE (cartoes_bloqueados>0 OR sinais_seguranca_30d>0) AND elegivel_simulacao<>0')
teste('historico_completo',f"SELECT COUNT(*) FROM {V} WHERE elegivel_simulacao=1 AND indice_em<'{INICIO}'")
teste('estado_elegiveis',f"""SELECT COUNT(*) FROM {V} WHERE elegivel_simulacao=1 AND
 (motivo_inicial<>'CARTAO_NAO_DESBLOQUEADO' OR decisao_inicial<>'RECUSADA' OR COALESCE(estado_cartao_indice,'')<>'NAO_DESBLOQUEADO'
 OR COALESCE(cartoes_estado_ausente,-1)<>0 OR COALESCE(cartoes_bloqueados,-1)<>0 OR COALESCE(sinais_seguranca_30d,-1)<>0)""")
teste('preferencia_elegiveis',f"""SELECT COUNT(*) FROM {V} WHERE elegivel_simulacao=1 AND
 (COALESCE(app_permitido,0)=0 AND COALESCE(email_permitido,0)=0 OR
 canal_crm_simulado IS NULL OR (canal_crm_simulado='APP' AND COALESCE(app_permitido,0)<>1)
 OR (canal_crm_simulado='EMAIL' AND (COALESCE(email_permitido,0)<>1 OR app_permitido=1))
 OR canal_crm_simulado NOT IN ('APP','EMAIL'))""")
teste('excluidos_sem_acao',f'SELECT COUNT(*) FROM {V} WHERE elegivel_simulacao=0 AND (canal_crm_simulado IS NOT NULL OR acao_simulada IS NOT NULL OR indice_selecionado<>0 OR base_piloto_30d<>0)')
teste('elegiveis_acao',f"SELECT COUNT(*) FROM {V} WHERE elegivel_simulacao=1 AND COALESCE(acao_simulada,'')<>'ORIENTAR_DESBLOQUEIO_FLUXO_OFICIAL'")
# Verifica completude da seleção, não apenas segurança: todo caso que satisfaz as condições é elegível.
teste('elegibilidade_completa',f"""SELECT COUNT(*) FROM {V} WHERE elegivel_simulacao<>CASE WHEN
 decisao_inicial='RECUSADA' AND motivo_inicial='CARTAO_NAO_DESBLOQUEADO' AND indice_em>='{INICIO}'
 AND cartoes_emitidos_ate_indice>0 AND cartoes_estado_ausente=0 AND cartoes_bloqueados=0 AND sinais_seguranca_30d=0
 AND estado_cartao_indice='NAO_DESBLOQUEADO' AND estado_em IS NOT NULL AND (app_permitido=1 OR email_permitido=1)
 THEN 1 ELSE 0 END""")
teste('indices_total',f'SELECT COUNT(*) FROM {I}',scalar(f'SELECT COUNT(DISTINCT cliente_id) FROM {V} WHERE elegivel_simulacao=1'))
teste('indices_cliente_unico',f'SELECT COUNT(*)-COUNT(DISTINCT cliente_id) FROM {I}')
teste('indices_chave',f'SELECT COUNT(*)-COUNT(DISTINCT episodio_id) FROM {I}')
teste('indices_primeiro_elegivel',f'''SELECT COUNT(*) FROM {I} i JOIN {V} c ON i.cliente_id=c.cliente_id
 WHERE c.elegivel_simulacao=1 AND (c.indice_em<i.indice_em OR (c.indice_em=i.indice_em AND c.episodio_id<i.episodio_id))''')
teste('indices_maturidade',f"""SELECT COUNT(*) FROM {I} WHERE janela_30d_completa<>CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(indice_em)>{JANELA} THEN 1 ELSE 0 END
 OR janela_7d_completa<>CASE WHEN unix_timestamp('{CORTE}')-unix_timestamp(indice_em)>604800 THEN 1 ELSE 0 END OR janela_30d_completa>janela_7d_completa""")
teste('indices_historico',f'''WITH ag AS (SELECT i.episodio_id,COUNT(e.episodio_id) n FROM {I} i LEFT JOIN {E} e ON e.cliente_id=i.cliente_id
 AND e.episodio_id<>i.episodio_id AND e.confirmacao_em<i.indice_em AND unix_timestamp(e.confirmacao_em)>=unix_timestamp(i.indice_em)-{JANELA} GROUP BY i.episodio_id)
 SELECT COUNT(*) FROM {I} i JOIN ag b ON i.episodio_id=b.episodio_id WHERE i.confirmacoes_antes_30d<>b.n OR i.faixa_uso_anterior<>
 CASE WHEN b.n=0 THEN 'SEM_CONFIRMACAO_ANTERIOR' ELSE 'COM_CONFIRMACAO_ANTERIOR' END''')
teste('selecionados_reconciliados',f'SELECT SUM(indice_selecionado) FROM {V}',scalar(f'SELECT COUNT(*) FROM {I}'))
teste('maduros_reconciliados',f'SELECT SUM(base_piloto_30d) FROM {V}',scalar(f'SELECT SUM(janela_30d_completa) FROM {I}'))
teste('resumo_episodios',f'SELECT SUM(episodios) FROM {Z}',scalar(f'SELECT COUNT(*) FROM {V}'))
for dest,orig in [('episodios_elegiveis','elegivel_simulacao'),('indices_selecionados','indice_selecionado'),('indices_maduros_30d','base_piloto_30d'),('valor_solicitado_centavos','valor_centavos')]:
    teste('resumo_'+dest,f'SELECT SUM({dest}) FROM {Z}',scalar(f'SELECT SUM({orig}) FROM {V}'))
teste('resumo_limites',f'SELECT COUNT(*) FROM {Z} WHERE episodios_elegiveis>episodios OR indices_selecionados>episodios_elegiveis OR indices_maduros_30d>indices_selecionados OR clientes_distintos>episodios')
# Cenários adversos: o MESMO motor de classificação sobre entradas isoladas.
# Não alteram Silver/Gold nem entram no piloto.
casos=[
 ('APP_PRIORITARIO','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00','NAO_DESBLOQUEADO',0,0,0,1,1,'11_ELEGIVEL_SIMULACAO','APP'),
 ('EMAIL_ALTERNATIVO','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00','NAO_DESBLOQUEADO',0,0,0,0,1,'11_ELEGIVEL_SIMULACAO','EMAIL'),
 ('SEM_PREFERENCIA','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00','NAO_DESBLOQUEADO',0,0,0,None,None,'09_SEM_PREFERENCIA_PERMITIDA',None),
 ('SEM_ESTADO','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00',None,1,0,0,1,1,'08_ESTADO_NAO_VERIFICADO',None),
 ('ESTADO_DIVERGENTE','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00','ATIVO',0,0,0,1,1,'08_ESTADO_NAO_VERIFICADO',None),
 ('OUTRO_ESTADO_AUSENTE','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00','NAO_DESBLOQUEADO',1,0,0,1,1,'08_ESTADO_NAO_VERIFICADO',None),
 ('OUTRO_CARTAO_BLOQUEADO','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00','NAO_DESBLOQUEADO',0,1,0,1,1,'06_SEGURANCA_CLIENTE',None),
 ('ALERTA_RECENTE','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-03-01 00:00:00','NAO_DESBLOQUEADO',0,0,1,1,1,'06_SEGURANCA_CLIENTE',None),
 ('SEGURANCA_DIRETA','RECUSADA','SUSPEITA_FRAUDE','2025-03-01 00:00:00','ATIVO',0,0,1,1,1,'02_MOTIVO_SEGURANCA',None),
 ('RENOVACAO','RECUSADA','CARTAO_VENCIDO','2025-03-01 00:00:00','VENCIDO',0,0,0,1,1,'10_RENOVACAO_NAO_VALIDADA',None),
 ('HISTORICO_CURTO','RECUSADA','CARTAO_NAO_DESBLOQUEADO','2025-01-15 00:00:00','NAO_DESBLOQUEADO',0,0,0,1,1,'07_HISTORICO_INCOMPLETO',None),
 ('INDETERMINADA','INDETERMINADA',None,'2025-03-01 00:00:00','ATIVO',0,0,0,1,1,'01_INDETERMINADA',None),
 ('FINANCEIRO','RECUSADA','LIMITE_INSUFICIENTE','2025-03-01 00:00:00','ATIVO',0,0,0,1,1,'03_RESTRICAO_FINANCEIRA',None),
 ('OPERACIONAL','RECUSADA','FALHA_OPERACIONAL','2025-03-01 00:00:00','ATIVO',0,0,0,1,1,'04_PRODUTO_OPERACOES',None),
 ('MOTIVO_NOVO','RECUSADA','MOTIVO_NAO_MAPEADO','2025-03-01 00:00:00','ATIVO',0,0,0,1,1,'05_FORA_ESCOPO',None)
]
fc=['episodio_id','decisao_inicial','motivo_inicial','indice_em','estado_cartao_indice','cartoes_estado_ausente','cartoes_bloqueados','sinais_seguranca_30d','app_permitido','email_permitido','status_esperado','canal_esperado']
def lit_teste(x): return 'NULL' if x is None else str(x) if isinstance(x,int) else "'"+x.replace("'","''")+"'"
qteste=' UNION ALL '.join('SELECT '+','.join(lit_teste(x)+' AS '+k for k,x in zip(fc,r)) for r in casos)
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_teste_casos AS {qteste}')
for dest,sql in [
 ('pg_crm_teste_origem','SELECT episodio_id,decisao_inicial,motivo_inicial,indice_em FROM pg_crm_teste_casos'),
 ('pg_crm_teste_estado','SELECT episodio_id,2 cartoes_emitidos_ate_indice,cartoes_estado_ausente,cartoes_bloqueados,estado_cartao_indice,CASE WHEN estado_cartao_indice IS NOT NULL THEN indice_em END estado_em FROM pg_crm_teste_casos'),
 ('pg_crm_teste_pref','SELECT episodio_id,app_permitido,email_permitido,CASE WHEN app_permitido IS NOT NULL THEN indice_em END app_preferencia_em,CASE WHEN email_permitido IS NOT NULL THEN indice_em END email_preferencia_em FROM pg_crm_teste_casos'),
 ('pg_crm_teste_seguranca','SELECT episodio_id,sinais_seguranca_30d,CASE WHEN sinais_seguranca_30d>0 THEN indice_em END ultimo_sinal_seguranca_em FROM pg_crm_teste_casos')]:
    spark.sql(f'CREATE OR REPLACE TEMP VIEW {dest} AS {sql}')
qad=qclass.replace('pg_crm_origem','pg_crm_teste_origem').replace('pg_crm_estado','pg_crm_teste_estado').replace('pg_crm_pref','pg_crm_teste_pref').replace('pg_crm_seguranca','pg_crm_teste_seguranca')
spark.sql(f'CREATE OR REPLACE TEMP VIEW pg_crm_teste_resultado AS {qad}')
teste('cenarios_adversos_total','SELECT COUNT(*) FROM pg_crm_teste_resultado',len(casos))
teste('cenarios_adversos_decisao',"""SELECT COUNT(*) FROM pg_crm_teste_casos c LEFT JOIN pg_crm_teste_resultado r ON c.episodio_id=r.episodio_id
 WHERE r.episodio_id IS NULL OR r.status_elegibilidade<>c.status_esperado OR NOT(r.canal_crm_simulado <=> c.canal_esperado)
 OR r.elegivel_simulacao<>CASE WHEN c.status_esperado='11_ELEGIVEL_SIMULACAO' THEN 1 ELSE 0 END""")
# O esquema de seleção não permite vazar desfechos do evento corrente.
proibidos={'recuperou_7d','confirmou_7d','confirmacao_em','aprovacao_em','receita_centavos','contribuicao_centavos','fim_em','recorrente_30d','volume_liquido_centavos'}
assert not proibidos.intersection(spark.table(V).columns) and not proibidos.intersection(spark.table(I).columns)
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks), [x for x in checks if x[-1]!='APROVADO']
print(f'RECONCILIACOES ELEGIBILIDADE: {len(checks)}/{len(checks)} APROVADAS')

# COMMAND ----------

views={'elegibilidade_crm':'pg_crm_final','indices_piloto_crm':'pg_crm_indices','resumo_elegibilidade_crm':'pg_crm_resumo'}
for nome,v in views.items():
    dest=f'{G}.{nome}_{U}'
    spark.sql(f'CREATE OR REPLACE TABLE {dest} USING DELTA AS SELECT * FROM {v}')
    for x,y in [(dest,v),(v,dest)]:
        assert scalar(f'SELECT COUNT(*) FROM (SELECT * FROM {x} EXCEPT ALL SELECT * FROM {y}) z')==0,dest
    print(dest,scalar(f'SELECT COUNT(*) FROM {dest}'),'registros reconciliados')
audit.withColumn('execucao_priorizacao_id',pf.lit(p.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_elegibilidade_{U}')
n_indice=scalar(f'SELECT COUNT(*) FROM {G}.indices_piloto_crm_{U}')
n_maduro=scalar(f'SELECT SUM(janela_30d_completa) FROM {G}.indices_piloto_crm_{U}')
spark.createDataFrame([(RUN,p.execucao_id,len(checks),len(views),n_indice,n_maduro,POLITICA,'APROVADO')],
 'execucao_id STRING, execucao_priorizacao_id STRING, testes LONG, tabelas LONG, indices LONG, indices_maduros LONG, politica_versao STRING, status STRING').withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO'")==1
T=f'{G}.elegibilidade_crm_{U}'; I=f'{G}.indices_piloto_crm_{U}'
display(spark.sql(f'''SELECT status_elegibilidade,COUNT(*) episodios,COUNT(DISTINCT cliente_id) clientes_distintos,
 SUM(elegivel_simulacao) episodios_elegiveis,SUM(indice_selecionado) indices_selecionados,SUM(base_piloto_30d) indices_maduros_30d
 FROM {T} GROUP BY status_elegibilidade ORDER BY status_elegibilidade'''))
display(spark.sql(f'''SELECT canal_crm_simulado,faixa_uso_anterior,COUNT(*) indices,
 SUM(janela_30d_completa) indices_maduros_30d,SUM(1-janela_30d_completa) indices_imaturos_30d
 FROM {I} GROUP BY canal_crm_simulado,faixa_uso_anterior ORDER BY canal_crm_simulado,faixa_uso_anterior'''))
print('Politica hipotetica, dados sinteticos, sem contatos. Elegibilidade para simulacao nao e consentimento legal nem autorizacao operacional. Renovacao pendente; nenhuma flexibilizacao de seguranca.')
print(f'ELEGIBILIDADE CRM: APROVADO | Testes: {len(checks)} | Tabelas: {len(views)} | Indices: {n_indice} | Maduros 30d: {n_maduro}')