# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from uuid import uuid4
from hashlib import sha256
from decimal import Decimal
from math import isfinite
import json
from pyspark.sql import functions as pf
spark.conf.set('spark.sql.session.timeZone','UTC')
G='workspace.pagamentos_gold'; C='workspace.pagamentos_controle'; U='escala_5000'
RUN=str(uuid4()); VERSAO='PAINEL_PAGAMENTOS_V1'
T=f'{G}.pacote_interface_pagamentos_{U}'; M=f'{C}.manifesto_pacote_interface_{U}'
def scalar(q): return spark.sql(q).first()[0]
def manifesto(n):
    rows=spark.table(f'{C}.manifesto_{n}_{U}').collect()
    assert len(rows)==1, f'Manifesto ausente ou duplicado: {n}'
    return rows[0]
s=manifesto('silver_episodios')
assert s.status=='APROVADO_ESTRUTURAL' and s.testes_silver==69 and s.testes_episodios==12
assert s.tentativas==164279 and s.episodios_estimados==158361
# Todos os manifestos da camada Gold, em ordem. Não somar repetição da mesma execução.
etapas=[
 ('diagnostico',34,5,'silver_episodios','execucao_silver_id'),
 ('friccoes',47,5,'diagnostico','execucao_diagnostico_id'),
 ('segmentacao',64,3,'friccoes','execucao_friccoes_id'),
 ('coortes',31,3,'segmentacao','execucao_segmentacao_id'),
 ('priorizacao',60,3,'coortes','execucao_coortes_id'),
 ('elegibilidade',48,3,'priorizacao','execucao_priorizacao_id'),
 ('experimento',35,4,'elegibilidade','execucao_elegibilidade_id'),
 ('simulacao_crm',36,4,'experimento','execucao_experimento_id'),
 ('base_modelo_recorrencia',32,3,'simulacao_crm','execucao_simulacao_id'),
 ('modelagem_recorrencia',56,5,'base_modelo_recorrencia','execucao_base_id'),
 ('governanca_recorrencia',49,6,'modelagem_recorrencia','execucao_modelagem_id')]
mans={'silver_episodios':s}
for nome,nt,tab,anterior,campo in etapas:
    r=manifesto(nome); mans[nome]=r
    assert r.status==('APROVADO_ESTRUTURAL' if nome in ['base_modelo_recorrencia','modelagem_recorrencia','governanca_recorrencia'] else 'APROVADO'),nome
    assert r.testes==nt and r.tabelas==tab and getattr(r,campo)==mans[anterior].execucao_id,nome
    # Auditoria pertence à MESMA execução, sem linhas extras de execuções antigas.
qau=' UNION ALL '.join(f"""SELECT '{n}' etapa,COUNT(*) total,
 SUM(CASE WHEN execucao_id='{mans[n].execucao_id}' AND status='APROVADO' THEN 1 ELSE 0 END) aprovados
 FROM {C}.auditoria_{n}_{U}""" for n,_,_,_,_ in etapas)
auditorias={r['etapa']:(r['total'],r['aprovados']) for r in spark.sql(qau).collect()}
assert all(auditorias[n]==(nt,nt) for n,nt,_,_,_ in etapas)
e=mans['elegibilidade']; ex=mans['experimento']; sim=mans['simulacao_crm']; b=mans['base_modelo_recorrencia']; mod=mans['modelagem_recorrencia']; gov=mans['governanca_recorrencia']
assert e.indices==1046 and e.indices_maduros==1038 and ex.tratamento==ex.controle==519
assert sim.cenarios==6 and sim.repeticoes==500
assert b.execucao_silver_id==s.execucao_id and b.observacoes==33832 and b.variaveis==13
assert mod.previsoes==15968 and mod.replicas==500 and gov.execucao_base_id==b.execucao_id and gov.hash_artefato==mod.hash_artefato
assert gov.modelo==mod.modelo and gov.liberacao=='BLOQUEADO_SEM_VALIDACAO_REAL'
# 201 = 81 piloto + 39 geração ampliada + 81 tratamento ampliado, conforme histórico confirmado.
# 492 = verificações em 11 etapas Gold, revalidadas acima; não são testes únicos de regras.
assert sum(x[1] for x in etapas)==492 and sum(x[2] for x in etapas)==44
spark.sql(f'DROP TABLE IF EXISTS {M}')
print('CADEIA GOLD: 11/11 ETAPAS | 492/492 verificacoes atuais | 44 tabelas de origem.')

# COMMAND ----------

# Cada seção tem grão fixo; nenhuma coluna livre, cliente/cartão/tentativa/estabelecimento ou binário.
def gold(n): return f'{G}.{n}_{U}'
# especificação: nome da seção, origem, chave, colunas, quantidade mínima, máxima
specs={}
def sec(n,origem,chave,campos,minimo,maximo=None):
    cols=campos.split(); keys=chave.split()
    assert set(keys)<=set(cols) and len(cols)==len(set(cols))
    specs[n]=(origem,keys,cols,minimo,minimo if maximo is None else maximo)
sec('resumo',gold('resumo_executivo'),'tentativas',
 'tentativas aprovadas recusadas indeterminadas retransmissoes volume_tentativas_recusadas_centavos episodios aprovados_inicio recusados_inicio indeterminados_inicio base_7d recuperados_7d confirmados_7d sem_aprovacao_7d volume_recusado_inicio_centavos volume_sem_aprovacao_7d_centavos volume_confirmado_centavos volume_revertido_centavos volume_liquido_centavos receita_liquida_centavos custo_centavos perda_centavos contribuicao_centavos volume_investigavel_centavos episodios_investigaveis',1)
sec('autorizacoes_mensais',gold('autorizacoes_mensais'),'mes',
 'mes tentativas aprovadas recusadas indeterminadas retransmissoes volume_tentativas_centavos volume_aprovado_centavos volume_recusado_centavos',12)
sec('episodios_mensais',gold('episodios_mensais'),'mes',
 'mes episodios tentativas_associadas aprovados_inicio recusados_inicio indeterminados_inicio base_24h recuperados_24h base_7d recuperados_7d confirmados_7d sem_aprovacao_7d sem_acompanhamento_7d volume_episodios_centavos volume_recusado_inicio_centavos volume_sem_aprovacao_7d_centavos',12)
sec('financeiro_mensal',gold('financeiro_mensal'),'mes',
 'mes eventos confirmacoes reversoes eventos_perda volume_confirmado_centavos volume_revertido_centavos volume_liquido_centavos receita_liquida_centavos custo_centavos perda_centavos contribuicao_centavos',12)
sec('friccoes_mensais_canal',gold('friccoes_mensais_canal'),'mes canal',
 'mes canal episodios aprovados_inicio recusados_inicio indeterminados_inicio decisoes_definidas base_7d recuperados_7d confirmados_7d sem_aprovacao_7d volume_sem_aprovacao_7d_centavos',24)
sec('friccoes_canal',gold('friccoes_canal'),'canal',
 'canal episodios aprovados_inicio recusados_inicio indeterminados_inicio decisoes_definidas base_7d recuperados_7d confirmados_7d sem_aprovacao_7d volume_sem_aprovacao_7d_centavos taxa_recusa_padronizada meses_com_suporte',2)
sec('friccoes_motivo_canal',gold('friccoes_motivo_canal'),'canal motivo_inicial',
 'canal motivo_inicial motivo_investigavel episodios_recusados base_7d recuperados_7d confirmados_7d sem_aprovacao_7d volume_sem_aprovacao_7d_centavos decisoes_definidas_canal',14)
sec('friccoes_horario_canal',gold('friccoes_horario_canal'),'canal dia_semana hora_inicio_utc',
 'canal dia_semana hora_inicio_utc episodios decisoes_definidas recusados_inicio amostra_reduzida',56)
sec('segmentos',gold('segmentos_clientes'),'segmento',
 'segmento clientes episodios frequencia_2025 frequencia_90d friccoes_investigaveis_90d volume_investigavel_90d_centavos volume_liquido_centavos receita_liquida_centavos custo_centavos perda_centavos contribuicao_centavos recencia_media_dias',8)
sec('coortes_mensais',gold('coortes_mensais'),'mes_indice decisao_indice',
 'mes_indice decisao_indice clientes_indice base_30d imaturos_30d recorrentes_30d novas_confirmacoes_30d base_reduzida',2,22)
sec('coortes_uso_anterior',gold('coortes_uso_anterior'),'faixa_uso_anterior decisao_indice',
 'faixa_uso_anterior decisao_indice clientes_indice base_30d imaturos_30d recorrentes_30d novas_confirmacoes_30d base_reduzida',2,6)
sec('prioridades',gold('carteira_prioridades'),'regra_id',
 'regra_id motivo_inicial frente responsavel_proposto acao_proposta indicador_proposto tratamento_crm restricao investigavel_esperado posicao_na_frente episodios_recusados base_7d recuperados_7d confirmados_7d sem_aprovacao_7d clientes_sem_aprovacao_7d volume_sem_aprovacao_7d_centavos episodios_investigaveis volume_investigavel_centavos coorte_base_30d coorte_recorrentes_30d coorte_base_reduzida nivel_evidencia estimativa_esforco',7)
# A agregação das tabelas de grão individual ocorre no Spark. Nenhum ID é coletado ou exportado.
sec('crm_elegibilidade',f"""(SELECT status_elegibilidade,COUNT(*) episodios,COUNT(DISTINCT cliente_id) clientes_distintos,
 SUM(elegivel_simulacao) episodios_elegiveis,SUM(indice_selecionado) indices_selecionados,
 SUM(base_piloto_30d) indices_maduros_30d FROM {gold('elegibilidade_crm')} GROUP BY status_elegibilidade) z""",
 'status_elegibilidade','status_elegibilidade episodios clientes_distintos episodios_elegiveis indices_selecionados indices_maduros_30d',9)
sec('crm_estratos',f"""(SELECT canal_crm_simulado,faixa_uso_anterior,COUNT(*) indices,
 SUM(janela_30d_completa) indices_maduros_30d,SUM(1-janela_30d_completa) indices_imaturos_30d
 FROM {gold('indices_piloto_crm')} GROUP BY canal_crm_simulado,faixa_uso_anterior) z""",
 'canal_crm_simulado faixa_uso_anterior','canal_crm_simulado faixa_uso_anterior indices indices_maduros_30d indices_imaturos_30d',4)
sec('crm_equilibrio',gold('equilibrio_piloto_crm'),'estrato',
 'estrato clientes tratamento controle valor_medio_tratamento_brl valor_medio_controle_brl',4)
sec('crm_historico',f"""(SELECT COUNT(*) clientes,SUM(aprovou_7d) aprovacoes_7d,SUM(confirmou_7d) confirmacoes_7d,
 SUM(recorrente_30d) recorrentes_30d,SUM(contribuicao_30d_centavos) contribuicao_30d_centavos
 FROM {gold('referencia_historica_piloto_crm')}) z""",'clientes','clientes aprovacoes_7d confirmacoes_7d recorrentes_30d contribuicao_30d_centavos',1)
sec('crm_dimensionamento',gold('dimensionamento_piloto_crm'),'metrica efeito_alvo',
 'metrica unidade referencia_historica mde_teorico efeito_alvo n_teorico_por_grupo n_teorico_total n_disponivel_por_grupo amostra_suficiente_aprox eventos_esperados_por_grupo conclusao_planejamento',9)
sec('crm_simulacao',gold('efeitos_simulados_crm'),'cenario',
 'cenario resposta_bp reversao_bp perda_bp custo_premissa_centavos n_tratamento n_controle confirmados_t confirmados_c confirmacoes_extras_t perdas_extras_t incremento_1000_brl ic95_inf_1000_brl ic95_sup_1000_brl incremento_esperado_modelo_1000_brl resposta_equilibrio_pct resposta_meta_pct criterio_financeiro_simulado decisao_operacional limite_inferencia',6)
sec('crm_sensibilidade',gold('sensibilidade_amostra_crm'),'cenario n_por_grupo',
 'cenario n_por_grupo repeticoes media_incremento_1000_brl p025_incremento_1000_brl p975_incremento_1000_brl frequencia_ic_positivo frequencia_criterio interpretacao',10)
sec('crm_protecoes',gold('protecoes_simulacao_crm'),'cenario',
 'cenario violacoes_eligibilidade_teste contatos_reais_executados reclamacoes_reais descadastros_reais entregas_reais custo_real_centavos escopo liberacao',6)
sec('ml_modelos',gold('avaliacao_modelos_recorrencia'),'amostra modelo',
 'amostra modelo selecionado observacoes positivos prevalencia probabilidade_media ap auc_roc ks brier log_loss selecionados_10pct positivos_10pct precisao_10pct cobertura_10pct lift_10pct',6,7)
sec('ml_importancia',gold('interpretabilidade_modelo_recorrencia'),'tipo variavel_ou_familia',
 'modelo amostra tipo variavel_ou_familia n_variaveis repeticoes ap_base queda_ap_media desvio_permutacoes piora_brier_media',15)
sec('ml_monitoramento',gold('monitoramento_desempenho_recorrencia'),'data_ref',
 'data_ref amostra modelo observacoes positivos prevalencia probabilidade_media gap_calibracao ece_10_faixas ap_modelo ap_recencia delta_ap auc_roc brier_modelo brier_recencia melhoria_brier status_calibracao status_relativo',4)
sec('ml_psi',gold('monitoramento_distribuicoes_recorrencia'),'data_ref variavel',
 'data_ref amostra variavel referencia n_referencia observacoes n_faixas psi status_psi',54)
sec('ml_capacidade',f"(SELECT * FROM {gold('comparacao_capacidade_recorrencia')} WHERE nivel='AMOSTRA') z",'amostra capacidade_pct',
 'amostra capacidade_pct observacoes positivos selecionados sobreposicao positivos_modelo positivos_recencia delta_positivos precisao_modelo precisao_recencia delta_precisao cobertura_modelo cobertura_recencia lift_modelo lift_recencia',6)
sec('ml_incerteza',gold('incerteza_modelo_recorrencia'),'metrica',
 'modelo metrica estimativa ic95_inf ic95_sup clientes_distintos replicas',4)
sec('ml_incerteza_capacidade',gold('incerteza_capacidade_recorrencia'),'metrica',
 'modelo amostra capacidade_pct metrica estimativa ic95_inf ic95_sup clientes_distintos replicas',2)
sec('ml_friccao',gold('diagnostico_friccao_modelo_recorrencia'),'amostra segmento_friccao',
 'amostra segmento_friccao observacoes positivos prevalencia probabilidade_media ap_modelo ap_recencia selecionados_modelo_10pct selecionados_recencia_10pct positivos_modelo_10pct positivos_recencia_10pct',6)
sec('ml_governanca',f'{C}.decisao_governanca_recorrencia_{U}','modelo',
 'modelo recomendacao liberacao meses_alerta_calibracao delta_positivos_10pct delta_precisao_10pct ic95_inf_delta_precisao_pp ic95_sup_delta_precisao_pp restricoes',1)
# Nenhum SELECT * nos dados efetivamente coletados; filtro de nível acima é apenas subconsulta.
print('Contrato:',len(specs),'secoes de dados + metadados.')

# COMMAND ----------

def normal(v):
    if v is None or isinstance(v,(str,bool,int)):return v
    if isinstance(v,Decimal):
        assert v.is_finite()
        return int(v) if v==v.to_integral_value() else float(v)
    if isinstance(v,float):
        assert isfinite(v)
        return v
    raise TypeError(f'Tipo nao autorizado no pacote: {type(v)}')
def canon(obj):return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def h(txt):return sha256(txt.encode('utf-8')).hexdigest()
dados={}
for nome,(origem,keys,cols,minimo,maximo) in specs.items():
    rs=spark.sql(f"SELECT {','.join(cols)} FROM {origem} LIMIT {maximo+1}").collect()
    assert minimo<=len(rs)<=maximo,(nome,len(rs))
    lista=[{k:normal(r[k]) for k in cols} for r in rs]
    assert all(all(r[k] is not None for k in keys) for r in lista),nome
    assert len({tuple(r[k] for k in keys) for r in lista})==len(lista),nome
    dados[nome]=sorted(lista,key=lambda r:tuple(str(r[k]) for k in keys))
# Metadados públicos deliberadamente sem IDs de execução, nome de usuário, nome de workspace ou horário de execução.
dados['metadados']=[{'versao':VERSAO,'projeto':'Inteligencia de Pagamentos e Recuperacao de Receita',
 'natureza':'DADOS_SINTETICOS_SEM_CAMPANHA_REAL','periodo_inicio':'2025-01-01','periodo_fim_exclusivo':'2026-01-01',
 'fuso':'UTC','clientes':5000,'tentativas':164279,'episodios':158361,'verificacoes_rastreadas_ate_fase7':693,
 'verificacoes_gold_revalidadas':492,'tabelas_gold_origem':44,'contatos_reais':0,
 'limite':'SEM_CAUSALIDADE_SEM_AUTORIZACAO_OPERACIONAL','moeda':'BRL','unidade_monetaria_padrao':'CENTAVOS'}]

# COMMAND ----------

checks=[]
def check(nome,ok):checks.append((RUN,nome,1 if bool(ok) else 0,1,'APROVADO' if bool(ok) else 'REPROVADO'))
def soma(secao,campo):return sum(r[campo] for r in dados[secao])
def unico(secao):assert len(dados[secao])==1;return dados[secao][0]
r=unico('resumo')
check('cadeia_11_etapas',len(etapas)==11 and sum(x[1] for x in etapas)==492 and sum(x[2] for x in etapas)==44)
check('totais_origem',r['tentativas']==164279 and r['episodios']==158361 and r['recusados_inicio']==19655 and r['retransmissoes']==1969)
check('decisoes_tentativa',r['tentativas']==r['aprovadas']+r['recusadas']+r['indeterminadas'])
check('decisoes_episodio',r['episodios']==r['aprovados_inicio']+r['recusados_inicio']+r['indeterminados_inicio'])
check('janela_7d',r['base_7d']==19121 and r['recuperados_7d']==3051 and r['confirmados_7d']==2980 and r['sem_aprovacao_7d']==16070 and r['base_7d']==r['recuperados_7d']+r['sem_aprovacao_7d'])
check('volume_sem_aprovacao',r['volume_sem_aprovacao_7d_centavos']==303104900 and r['volume_investigavel_centavos']==217775700 and r['episodios_investigaveis']==11178)
check('financeiro_identidades',r['volume_liquido_centavos']==r['volume_confirmado_centavos']-r['volume_revertido_centavos'] and r['contribuicao_centavos']==r['receita_liquida_centavos']-r['custo_centavos']-r['perda_centavos'])
check('financeiro_totais',r['volume_liquido_centavos']==2368694300 and r['receita_liquida_centavos']==28370961 and r['contribuicao_centavos']==16571611)
meses={f'2025-{m:02d}' for m in range(1,13)}
check('meses_completos',all({x['mes'] for x in dados[z]}==meses for z in ['autorizacoes_mensais','episodios_mensais','financeiro_mensal','friccoes_mensais_canal']))
check('autorizacoes_reconciliadas',all(soma('autorizacoes_mensais',c)==r[c] for c in ['tentativas','aprovadas','recusadas','indeterminadas','retransmissoes']) and soma('autorizacoes_mensais','volume_recusado_centavos')==r['volume_tentativas_recusadas_centavos'])
check('episodios_reconciliados',all(soma('episodios_mensais',c)==r[c] for c in ['episodios','aprovados_inicio','recusados_inicio','indeterminados_inicio','base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos','volume_recusado_inicio_centavos']) and soma('episodios_mensais','tentativas_associadas')==r['tentativas'])
check('financeiro_reconciliado',all(soma('financeiro_mensal',c)==r[c] for c in ['volume_confirmado_centavos','volume_revertido_centavos','volume_liquido_centavos','receita_liquida_centavos','custo_centavos','perda_centavos','contribuicao_centavos']))
check('financeiro_mensal_identidades',all(x['volume_liquido_centavos']==x['volume_confirmado_centavos']-x['volume_revertido_centavos'] and x['contribuicao_centavos']==x['receita_liquida_centavos']-x['custo_centavos']-x['perda_centavos'] for x in dados['financeiro_mensal']))
check('dois_canais',len({x['canal'] for x in dados['friccoes_canal']})==2 and {x['canal'] for x in dados['friccoes_canal']}=={'PRESENCIAL','ONLINE'})
check('friccoes_mensais_reconciliadas',all(all(sum(x[c] for x in dados['friccoes_mensais_canal'] if x['mes']==m['mes'])==m[c] for c in ['episodios','recusados_inicio','base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']) for m in dados['episodios_mensais']))
check('friccoes_canal_reconciliadas',all(all(sum(x[c] for x in dados['friccoes_mensais_canal'] if x['canal']==m['canal'])==m[c] for c in ['episodios','recusados_inicio','base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']) for m in dados['friccoes_canal']))
# Taxa ponderada: comparar com tolerância para agregação distribuída, não igualdade binária.
pesos={m['mes']:m['aprovados_inicio']+m['recusados_inicio'] for m in dados['episodios_mensais']}
check('padronizacao_anual',all(m['meses_com_suporte']==12 and abs(m['taxa_recusa_padronizada']-sum(x['recusados_inicio']/x['decisoes_definidas']*pesos[x['mes']] for x in dados['friccoes_mensais_canal'] if x['canal']==m['canal'])/sum(pesos.values()))<1e-10 for m in dados['friccoes_canal']))
check('motivos_reconciliados',soma('friccoes_motivo_canal','episodios_recusados')==r['recusados_inicio'] and all(soma('friccoes_motivo_canal',c)==r[c] for c in ['base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']))
check('horarios_reconciliados',soma('friccoes_horario_canal','episodios')==r['episodios'] and soma('friccoes_horario_canal','recusados_inicio')==r['recusados_inicio'] and all(x['dia_semana'] in range(1,8) and x['hora_inicio_utc'] in [0,6,12,18] for x in dados['friccoes_horario_canal']))
check('segmentos_clientes',soma('segmentos','clientes')==5000 and soma('segmentos','episodios')==r['episodios'] and soma('segmentos','contribuicao_centavos')==r['contribuicao_centavos'])
check('coortes_reconciliadas',soma('coortes_mensais','clientes_indice')==4996 and all(soma('coortes_mensais',c)==soma('coortes_uso_anterior',c) for c in ['clientes_indice','base_30d','imaturos_30d','recorrentes_30d','novas_confirmacoes_30d']))
check('coortes_maturidade',all(x['base_30d']+x['imaturos_30d']==x['clientes_indice'] and 0<=x['recorrentes_30d']<=x['base_30d'] for z in ['coortes_mensais','coortes_uso_anterior'] for x in dados[z]))
check('prioridades_reconciliadas',soma('prioridades','episodios_recusados')==r['recusados_inicio'] and all(soma('prioridades',c)==r[c] for c in ['base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos','episodios_investigaveis','volume_investigavel_centavos']))
check('prioridade_seguranca_financeira',all(x['posicao_na_frente'] is None and x['tratamento_crm']!='HIPOTESE_PILOTO' for x in dados['prioridades'] if x['frente'] in ['SEGURANCA','RESTRICAO_FINANCEIRA']))
check('crm_universo',soma('crm_elegibilidade','episodios')==r['recusados_inicio']+r['indeterminados_inicio']==20801)
check('crm_funil',soma('crm_elegibilidade','episodios_elegiveis')==4538 and soma('crm_elegibilidade','indices_selecionados')==1046 and soma('crm_elegibilidade','indices_maduros_30d')==1038)
check('crm_estratos',soma('crm_estratos','indices')==1046 and soma('crm_estratos','indices_maduros_30d')==1038 and soma('crm_estratos','indices_imaturos_30d')==8)
check('crm_grupos',soma('crm_equilibrio','clientes')==1038 and soma('crm_equilibrio','tratamento')==soma('crm_equilibrio','controle')==519)
hi=unico('crm_historico')
check('crm_referencia',hi['clientes']==1038 and hi['confirmacoes_7d']==6 and hi['recorrentes_30d']==440 and hi['contribuicao_30d_centavos']==506)
check('crm_cenarios',len(dados['crm_simulacao'])==6 and all(x['n_tratamento']==x['n_controle']==519 and x['criterio_financeiro_simulado']==0 and x['decisao_operacional']=='NAO_LIBERAR_SEM_VALIDACAO_REAL' for x in dados['crm_simulacao']))
check('crm_sem_contato',all(x['contatos_reais_executados']==0 and x['violacoes_eligibilidade_teste']==0 and all(x[c] is None for c in ['reclamacoes_reais','descadastros_reais','entregas_reais','custo_real_centavos']) and x['liberacao']=='BLOQUEADO_SEM_DADOS_OPERACIONAIS' for x in dados['crm_protecoes']))
check('crm_sensibilidade',all(x['repeticoes']==500 for x in dados['crm_sensibilidade']) and len(dados['crm_sensibilidade'])==10)
check('ml_escolha',sum(x['selecionado'] for x in dados['ml_modelos'])==2 and all(x['modelo']==mod.modelo for x in dados['ml_modelos'] if x['selecionado']==1))
check('ml_amostras',all((x['observacoes'],x['positivos'])==((7818,1053) if x['amostra']=='VALIDACAO' else (8150,711)) for x in dados['ml_modelos']))
check('ml_monitoramento',len(dados['ml_monitoramento'])==4 and soma('ml_monitoramento','observacoes')==15968 and soma('ml_monitoramento','positivos')==1764)
check('ml_importancia_validacao',len(dados['ml_importancia'])==15 and all(x['amostra']=='VALIDACAO' and x['repeticoes']==10 for x in dados['ml_importancia']))
check('ml_psi_ancorado',len(dados['ml_psi'])==54 and all(x['referencia']=='TREINO' if x['variavel']!='probabilidade_modelo' else x['referencia']=='VALIDACAO_FORA_TREINO' and x['amostra']=='TESTE' for x in dados['ml_psi']))
check('ml_capacidade_10pct',all(any(y['amostra']==x['amostra'] and y['modelo']==mod.modelo and y['selecionado']==1 and y['selecionados_10pct']==x['selecionados'] and y['positivos_10pct']==x['positivos_modelo'] for y in dados['ml_modelos']) for x in dados['ml_capacidade'] if x['capacidade_pct']==10))
check('ml_friccao_reconciliada',all(sum(x['observacoes'] for x in dados['ml_friccao'] if x['amostra']==a)==n and sum(x['positivos'] for x in dados['ml_friccao'] if x['amostra']==a)==p for a,n,p in [('VALIDACAO',7818,1053),('TESTE',8150,711)]))
gm=unico('ml_governanca')
check('ml_bloqueio',gm['liberacao']==gov.liberacao=='BLOQUEADO_SEM_VALIDACAO_REAL' and gm['recomendacao']==gov.recomendacao and gm['modelo']==mod.modelo)
check('ml_delta_capacidade',any(x['amostra']=='TESTE' and x['capacidade_pct']==10 and x['delta_positivos']==gm['delta_positivos_10pct'] and abs(x['delta_precisao']-gm['delta_precisao_10pct'])<1e-12 for x in dados['ml_capacidade']))
check('contrato_secoes',len(dados)==len(specs)+1 and all(set(x)==set(specs[z][2]) for z in specs for x in dados[z]))
# Defesa em profundidade: nenhuma chave de entidade, executável, contato, data pessoal ou binário.
proibidos={'cliente_id','cartao_id','episodio_id','tentativa_id','estabelecimento_id','execucao_id','artefato','email','telefone','cpf','nome_cliente','endereco','chave_sorteio'}
check('sem_identificadores_individuais',all(not set(x)&proibidos for v in dados.values() for x in v))
check('campos_monetarios_centavos',all(isinstance(v,int) and not isinstance(v,bool) for l in dados.values() for x in l for k,v in x.items() if k.endswith('_centavos') and v is not None))
check('json_finito',all(isinstance(canon(x),str) for l in dados.values() for x in l))
assert all(x[-1]=='APROVADO' for x in checks),[x for x in checks if x[-1]!='APROVADO']

# COMMAND ----------

linhas=[]
for nome in sorted(dados):
    for i,obj in enumerate(dados[nome],1):
        js=canon(obj); linhas.append((VERSAO,nome,i,js,h(js)))
def hash_pacote(rows):
    # Ordem contratual: seção ascendente, ordem ascendente. Versão participa do hash.
    return h(VERSAO+'\n'+'\n'.join(f'{r[1]}|{r[2]}|{r[4]}' for r in sorted(rows,key=lambda x:(x[1],x[2]))))
digest=hash_pacote(linhas)
pacote=[(*x,digest) for x in linhas]
schema='versao STRING, secao STRING, ordem LONG, registro_json STRING, sha256_registro STRING, sha256_pacote STRING'
check('pacote_limite',len(pacote)<500 and all(len(x[3].encode('utf-8'))<10000 for x in pacote))
check('pacote_hash_registros',all(h(x[3])==x[4] and canon(json.loads(x[3]))==x[3] for x in pacote))
check('pacote_ordem_chave',len({(x[1],x[2]) for x in pacote})==len(pacote) and all([x[2] for x in pacote if x[1]==n]==list(range(1,len(dados[n])+1)) for n in dados))
check('pacote_hash_total',hash_pacote(pacote)==digest and all(x[5]==digest for x in pacote))
assert all(x[-1]=='APROVADO' for x in checks),[x for x in checks if x[-1]!='APROVADO']
spark.createDataFrame(pacote,schema).write.format('delta').mode('overwrite').saveAsTable(T)
# Round-trip exato somente de strings/inteiros (sem comparar floating-point distribuído).
grav=[tuple(r) for r in spark.sql(f'SELECT versao,secao,ordem,registro_json,sha256_registro,sha256_pacote FROM {T} ORDER BY secao,ordem').collect()]
check('persistencia_exata',grav==pacote)
check('persistencia_hash',hash_pacote(grav)==digest and all(h(x[3])==x[4] and x[5]==digest for x in grav))
check('persistencia_quantidade',len(grav)==len(pacote) and len({x[1] for x in grav})==len(dados))
audit=spark.createDataFrame(checks,'execucao_id STRING, teste STRING, observado LONG, esperado LONG, status STRING')
display(audit.groupBy('status').count())
assert all(x[-1]=='APROVADO' for x in checks),[x for x in checks if x[-1]!='APROVADO']
audit.withColumn('execucao_governanca_id',pf.lit(gov.execucao_id)).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(f'{C}.auditoria_pacote_interface_{U}')
spark.createDataFrame([(RUN,gov.execucao_id,mod.execucao_id,VERSAO,len(checks),1,len(dados),len(pacote),digest,'APROVADO_ESTRUTURAL')],
 'execucao_id STRING, execucao_governanca_id STRING, execucao_modelagem_id STRING, versao STRING, testes LONG, tabelas LONG, secoes LONG, registros LONG, sha256_pacote STRING, status STRING'
 ).withColumn('executado_em',pf.current_timestamp()).write.format('delta').mode('overwrite').saveAsTable(M)

# COMMAND ----------

assert scalar(f"SELECT COUNT(*) FROM {M} WHERE execucao_id='{RUN}' AND status='APROVADO_ESTRUTURAL'")==1
display(spark.sql(f'SELECT secao,COUNT(*) registros FROM {T} GROUP BY secao ORDER BY secao'))
print('SHA256 do pacote:',digest)
print('Somente agregados sinteticos; sem registros individuais, contato, modelo binario ou autorizacao operacional.')
print(f'PACOTE INTERFACE: APROVADO_ESTRUTURAL | Testes: {len(checks)} | Tabelas: 1 | Secoes: {len(dados)} | Registros: {len(pacote)}')

# COMMAND ----------

display(spark.sql(f'SELECT versao,secao,ordem,registro_json,sha256_registro,sha256_pacote FROM {T} ORDER BY secao,ordem'))