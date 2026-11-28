# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from collections import defaultdict, Counter
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from math import isfinite, isclose
import json

G='workspace.pagamentos_gold'
C='workspace.pagamentos_controle'
B='workspace.pagamentos_bronze'
S='workspace.pagamentos_silver'
U='escala_5000'
VERSAO='PAINEL_PAGAMENTOS_V1'
HASH_REFERENCIA='91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb'
spark.conf.set('spark.sql.session.timeZone','UTC')

resultados=[]
def verificar(nome, funcao):
    try:
        detalhe=funcao()
        resultados.append((nome,'APROVADO',str(detalhe)))
    except Exception as exc:
        resultados.append((nome,'PENDENTE',f'{type(exc).__name__}: {str(exc)[:450]}'))
    print(*resultados[-1],sep=' | ')

def exigir(condicao, mensagem):
    if not condicao:
        raise AssertionError(mensagem)

def um(nome):
    linhas=spark.table(nome).limit(2).collect()
    exigir(len(linhas)==1,f'{nome}: manifesto ausente ou duplicado')
    return linhas[0]

def controle(n): return f'{C}.{n}_{U}'
def manifesto(n): return um(controle('manifesto_'+n))
def escalar(q): return spark.sql(q).first()[0]
def canon(obj): return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def h(txt): return sha256(txt.encode('utf-8')).hexdigest()
def normal(v):
    if v is None or isinstance(v,(str,bool,int)): return v
    if isinstance(v,Decimal):
        exigir(v.is_finite(),'Decimal nao finito')
        return int(v) if v==v.to_integral_value() else float(v)
    if isinstance(v,float):
        exigir(isfinite(v),'Float nao finito')
        return v
    raise TypeError(f'Tipo nao autorizado: {type(v)}')

def iguais(a,b):
    # Contagens, centavos, chaves e strings são exatos; apenas medidas fracionárias têm tolerância.
    if isinstance(a,bool) or isinstance(b,bool): return type(a)==type(b) and a==b
    if isinstance(a,float) or isinstance(b,float):
        return isinstance(a,(int,float)) and isinstance(b,(int,float)) and isclose(a,b,rel_tol=0,abs_tol=1e-12)
    return type(a)==type(b) and a==b

def auditoria(n,ne,execucao,coluna='teste'):
    q=f"""SELECT COUNT(*) total, COUNT(DISTINCT {coluna}) distintos,
     SUM(CASE WHEN status='APROVADO' AND execucao_id='{execucao}' AND observado=esperado THEN 1 ELSE 0 END) validos
     FROM {controle(n)}"""
    a=spark.sql(q).first()
    exigir((a.total,a.distintos,a.validos)==(ne,ne,ne),f'{n}: {tuple(a)}; esperado {ne}/{ne}/{ne}')
    return ne

# COMMAND ----------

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
gold_esperadas=['autorizacoes_mensais', 'episodios_mensais', 'financeiro_mensal', 'recuperacao_por_motivo', 'resumo_executivo', 'friccoes_mensais_canal', 'friccoes_canal', 'friccoes_motivo_canal', 'friccoes_horario_canal', 'friccoes_estabelecimento_canal', 'perfil_clientes', 'segmentos_clientes', 'matriz_rfv_clientes', 'base_coortes', 'coortes_mensais', 'coortes_uso_anterior', 'carteira_prioridades', 'prioridades_motivo_canal', 'prioridades_frente', 'elegibilidade_crm', 'indices_piloto_crm', 'resumo_elegibilidade_crm', 'atribuicao_piloto_crm', 'equilibrio_piloto_crm', 'referencia_historica_piloto_crm', 'dimensionamento_piloto_crm', 'desfechos_simulados_crm', 'efeitos_simulados_crm', 'sensibilidade_amostra_crm', 'protecoes_simulacao_crm', 'base_modelo_recorrencia', 'perfil_temporal_modelo_recorrencia', 'perfil_amostras_modelo_recorrencia', 'avaliacao_modelos_recorrencia', 'previsoes_modelo_recorrencia', 'avaliacao_temporal_modelo_recorrencia', 'calibracao_modelo_recorrencia', 'incerteza_modelo_recorrencia', 'interpretabilidade_modelo_recorrencia', 'monitoramento_distribuicoes_recorrencia', 'monitoramento_desempenho_recorrencia', 'comparacao_capacidade_recorrencia', 'incerteza_capacidade_recorrencia', 'diagnostico_friccao_modelo_recorrencia', 'pacote_interface_pagamentos']
bronze_esperadas=['clientes','cartoes','estados_cartao','eventos_relacionamento','autorizacoes','eventos_financeiros']

def inventario(schema,nomes):
    rs=spark.sql(f'SHOW TABLES IN {schema}').collect()
    existentes={r.tableName for r in rs if not r.isTemporary}
    faltam={f'{n}_{U}' for n in nomes}-existentes
    exigir(not faltam,f'Tabelas ausentes: {sorted(faltam)}')
    return f'{len(nomes)} tabelas esperadas presentes'

verificar('inventario_bronze',lambda:inventario(B,bronze_esperadas))
verificar('inventario_silver',lambda:inventario(S,bronze_esperadas+['vinculos_episodios','episodios']))
verificar('inventario_gold',lambda:inventario(G,gold_esperadas))

mans={}
def geracao():
    linhas=spark.table(f'{C}.manifesto_{U}').limit(36).collect()
    exigir(len(linhas)==35,'Manifesto da geracao: esperadas 35 linhas')
    ids={x.execucao_id for x in linhas}
    exigir(len(ids)==1 and all(x.status=='APROVADO' for x in linhas),'Geracao com execucoes ou status divergentes')
    exigir(len({(x.lote_id,x.tabela) for x in linhas})==35,'Chave lote/tabela repetida')
    exigir(len({x.lote_id for x in linhas})==5 and {x.tabela for x in linhas}==set(bronze_esperadas)|{'verdade_vinculos'},'Inventario da geracao')
    global ID_GERACAO
    ID_GERACAO=next(iter(ids))
    auditoria('auditoria_geracao',39,ID_GERACAO)
    return '35 manifestos de lote/tabela; 39 verificacoes'

def silver():
    s=manifesto('silver_episodios'); mans['silver_episodios']=s
    exigir(s.status=='APROVADO_ESTRUTURAL' and (s.testes_silver,s.testes_episodios,s.tentativas,s.episodios_estimados)==(69,12,164279,158361),'Manifesto Silver divergente')
    exigir(s.execucao_geracao_id==ID_GERACAO,'Silver nao pertence a geracao atual')
    auditoria('resultados_qualidade',69,s.execucao_id,'teste_id')
    auditoria('auditoria_episodios',12,s.execucao_id)
    return '69 + 12 verificacoes da mesma execucao'

def etapa(nome,nt,tab,anterior,campo):
    m=manifesto(nome); mans[nome]=m
    status='APROVADO_ESTRUTURAL' if nome in ('base_modelo_recorrencia','modelagem_recorrencia','governanca_recorrencia') else 'APROVADO'
    exigir((m.status,m.testes,m.tabelas)==(status,nt,tab),'Status/contagem divergente')
    exigir(getattr(m,campo)==mans[anterior].execucao_id,'Manifesto nao encadeia com a etapa anterior')
    auditoria('auditoria_'+nome,nt,m.execucao_id)
    return f'{nt}/{nt} verificacoes; {tab} tabelas'

def pacote_manifesto():
    p=manifesto('pacote_interface'); mans['pacote_interface']=p
    exigir((p.status,p.versao,p.testes,p.tabelas,p.secoes,p.registros)==('APROVADO_ESTRUTURAL',VERSAO,52,1,30,325),'Manifesto do pacote divergente')
    exigir(p.execucao_governanca_id==mans['governanca_recorrencia'].execucao_id and p.execucao_modelagem_id==mans['modelagem_recorrencia'].execucao_id,'Pacote de outra execucao')
    auditoria('auditoria_pacote_interface',52,p.execucao_id)
    return '52 verificacoes; pacote encadeado'

verificar('manifesto_geracao',geracao)
verificar('manifesto_silver',silver)
for args in etapas: verificar('manifesto_'+args[0],lambda args=args:etapa(*args))
verificar('manifesto_pacote',pacote_manifesto)

# COMMAND ----------

def reconciliar_origens():
    manifesto_geracao=spark.table(f'{C}.manifesto_{U}').groupBy('tabela').sum('registros').collect()
    esperados={r.tabela:r[1] for r in manifesto_geracao}
    for nome,esperado in esperados.items():
        schema=C if nome=='verdade_vinculos' else B
        observado=escalar(f'SELECT COUNT(*) FROM {schema}.{nome}_{U}')
        exigir(observado==esperado,f'{nome}: {observado} != {esperado}')
    for nome,esperado in [('clientes',5000),('autorizacoes',164279),('vinculos_episodios',164279),('episodios',158361)]:
        observado=escalar(f'SELECT COUNT(*) FROM {S}.{nome}_{U}')
        exigir(observado==esperado,f'Silver {nome}: {observado} != {esperado}')
    return 'Totais Bronze, verdade sintetica e Silver conferidos por leitura'
verificar('totais_origens',reconciliar_origens)

def validar_referencias():
    b=mans['base_modelo_recorrencia']; mod=mans['modelagem_recorrencia']; gov=mans['governanca_recorrencia']
    e=mans['elegibilidade']; ex=mans['experimento']; sim=mans['simulacao_crm']
    exigir((e.indices,e.indices_maduros,ex.tratamento,ex.controle,sim.cenarios,sim.repeticoes)==(1046,1038,519,519,6,500),'CRM divergente')
    exigir(b.execucao_silver_id==mans['silver_episodios'].execucao_id and (b.observacoes,b.variaveis)==(33832,13),'Base temporal divergente')
    exigir((mod.previsoes,mod.replicas)==(15968,500) and gov.execucao_base_id==b.execucao_id and gov.hash_artefato==mod.hash_artefato and gov.modelo==mod.modelo,'Modelo/artefato divergente')
    exigir(gov.liberacao=='BLOQUEADO_SEM_VALIDACAO_REAL' and gov.recomendacao=='PREFERIR_RECENCIA_COMO_REFERENCIA_DE_PRIORIZACAO','Governanca divergente')
    return 'CRM e modelo com restricoes mantidas'
verificar('referencias_cruzadas',validar_referencias)

# COMMAND ----------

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
# Somente agregados autorizados.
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

# COMMAND ----------

dados={}
def validar_retrato(linhas):
    exigir(len(linhas)==325,'Quantidade de registros divergente')
    exigir(all(x[0]==VERSAO and x[5]==HASH_REFERENCIA for x in linhas),'Versao ou hash de referencia mudou')
    digest=h(VERSAO+'\n'+'\n'.join(f'{x[1]}|{x[2]}|{x[4]}' for x in sorted(linhas,key=lambda x:(x[1],x[2]))))
    exigir(digest==HASH_REFERENCIA,'Conteudo nao corresponde ao retrato aprovado')
    grupos=defaultdict(list)
    for _,secao,ordem,registro,hash_linha,_ in linhas:
        obj=json.loads(registro)
        exigir(h(registro)==hash_linha and canon(obj)==registro,f'{secao}/{ordem}: hash ou JSON divergente')
        grupos[secao].append((ordem,obj))
    exigir(set(grupos)==set(specs)|{'metadados'},'Secoes divergentes')
    for nome,items in grupos.items():
        items.sort(key=lambda x:x[0])
        exigir([i for i,_ in items]==list(range(1,len(items)+1)),f'Ordens divergentes: {nome}')
        objetos=[x for _,x in items]
        if nome in specs:
            _,keys,cols,mi,ma=specs[nome]
            exigir(mi<=len(objetos)<=ma and all(set(x)==set(cols) for x in objetos),f'Contrato: {nome}')
            exigir(len({tuple(x[k] for k in keys) for x in objetos})==len(objetos),f'Chaves: {nome}')
        grupos[nome]=objetos
    exigir(len(grupos['metadados'])==1,'Metadados duplicados')
    return dict(grupos)

def retrato():
    global dados
    linhas=[tuple(r) for r in spark.sql(f'SELECT versao,secao,ordem,registro_json,sha256_registro,sha256_pacote FROM {gold("pacote_interface_pagamentos")} LIMIT 326').collect()]
    dados=validar_retrato(linhas)
    exigir(mans['pacote_interface'].sha256_pacote==HASH_REFERENCIA,'Manifesto e retrato divergentes')
    return f'30 secoes; 325 registros; SHA-256 {HASH_REFERENCIA}'
verificar('integridade_snapshot',retrato)

def comparar_secao(nome):
    origem,keys,cols,mi,ma=specs[nome]
    linhas=spark.sql(f"SELECT {','.join(cols)} FROM {origem} LIMIT {ma+1}").collect()
    exigir(mi<=len(linhas)<=ma,'Cardinalidade fora do contrato')
    atual=[{k:normal(r[k]) for k in cols} for r in linhas]
    chave=lambda x:tuple(x[k] for k in keys)
    esperado={chave(x):x for x in dados[nome]}
    observado={chave(x):x for x in atual}
    exigir(len(observado)==len(atual) and observado.keys()==esperado.keys(),'Chaves ou cardinalidade divergentes')
    pequenos=0
    for k,x in observado.items():
        for col,v in x.items():
            e=esperado[k][col]
            # Centavos e contagens nunca recebem tolerância.
            if col.endswith('_centavos') or isinstance(e,int) and not isinstance(e,bool):
                exigir(type(v)==type(e) and v==e,f'{nome}/{col}: inteiro divergente')
            else:
                exigir(iguais(v,e),f'{nome}/{col}: valor divergente')
                if v!=e: pequenos+=1
    return f'{len(atual)} registros; {pequenos} diferencas fracionarias ate 1e-12'
for n in specs: verificar('origem_'+n,lambda n=n:comparar_secao(n))

# COMMAND ----------

def taxa_padronizada_racional(mensais,anuais):
    pesos=defaultdict(int)
    campos=['episodios','aprovados_inicio','recusados_inicio','indeterminados_inicio','decisoes_definidas','base_7d','recuperados_7d','confirmados_7d','sem_aprovacao_7d','volume_sem_aprovacao_7d_centavos']
    for x in mensais: pesos[x['mes']]+=x['decisoes_definidas']
    exigir(len(mensais)==24 and len(pesos)==12 and len(anuais)==2,'Cardinalidade da padronizacao divergente')
    exigir({x['canal'] for x in anuais}=={'ONLINE','PRESENCIAL'},'Canais divergentes')
    saida=[]
    for a in anuais:
        canal=a['canal']; linhas=[x for x in mensais if x['canal']==canal]
        exigir(len(linhas)==12 and {x['mes'] for x in linhas}==set(pesos) and all(x['decisoes_definidas']>0 for x in linhas),'Suporte mensal incompleto')
        exigir(all(sum(x[k] for x in linhas)==a[k] for k in campos),'Totais mensais nao reconciliados')
        exata=sum(Fraction(x['recusados_inicio']*pesos[x['mes']],x['decisoes_definidas']) for x in linhas)/sum(pesos.values())
        exigir(a['meses_com_suporte']==12 and a['taxa_recusa_padronizada'] is not None,'Padronizacao sem suporte')
        erro=abs(float(exata)-a['taxa_recusa_padronizada'])
        exigir(erro<=1e-12,f'{canal}: taxa armazenada diverge em {erro:.16g}')
        # Alternativa candidata: pesos inteiros em escala fixa, sem soma de doubles.
        escala=10**12
        term=[((x['recusados_inicio']*escala+x['decisoes_definidas']//2)//x['decisoes_definidas'])*pesos[x['mes']] for x in linhas]
        exigir(sum(term)<2**63,'Escala fixa excede BIGINT')
        fixa=Fraction(sum(term),sum(pesos.values())*escala)
        exigir(abs(fixa-exata)<=Fraction(1,2*escala),'Erro da alternativa em escala fixa')
        flutuantes=[x['recusados_inicio']/x['decisoes_definidas']*pesos[x['mes']] for x in linhas]
        a1=sum(flutuantes)/sum(pesos.values()); a2=sum(reversed(flutuantes))/sum(pesos.values())
        saida.append((canal,float(exata),a['taxa_recusa_padronizada'],erro,float(fixa),abs(a1-a2)))
    return saida

def padronizacao():
    mensais=[r.asDict() for r in spark.sql(f'SELECT {",".join(specs["friccoes_mensais_canal"][2])} FROM {gold("friccoes_mensais_canal")} LIMIT 25').collect()]
    anuais=[r.asDict() for r in spark.sql(f'SELECT {",".join(specs["friccoes_canal"][2])} FROM {gold("friccoes_canal")} LIMIT 3').collect()]
    linhas=taxa_padronizada_racional(mensais,anuais)
    display(spark.createDataFrame(linhas,'canal STRING, taxa_racional DOUBLE, taxa_armazenada DOUBLE, erro_abs DOUBLE, taxa_escala_fixa DOUBLE, diferenca_ordem_soma_python DOUBLE'))
    return 'Taxas atuais reconciliadas; causa historica do 05B ainda nao demonstrada'
verificar('05B_taxa_padronizada',padronizacao)

# COMMAND ----------

def soma(z,k): return sum(x[k] for x in dados[z])
def unico(z):
    exigir(len(dados[z])==1,f'{z}: esperado registro unico')
    return dados[z][0]

def indicadores_financeiros():
    r=unico('resumo')
    exigir((r['tentativas'],r['episodios'],r['recusados_inicio'],r['base_7d'],r['recuperados_7d'],r['confirmados_7d'],r['sem_aprovacao_7d'])==(164279,158361,19655,19121,3051,2980,16070),'Funil divergente')
    exigir(r['tentativas']==sum(r[c] for c in ['aprovadas','recusadas','indeterminadas']) and r['base_7d']==r['recuperados_7d']+r['sem_aprovacao_7d'],'Denominadores divergentes')
    exigir((r['volume_sem_aprovacao_7d_centavos'],r['volume_investigavel_centavos'],r['contribuicao_centavos'])==(303104900,217775700,16571611),'Montantes divergentes')
    exigir(r['volume_liquido_centavos']==r['volume_confirmado_centavos']-r['volume_revertido_centavos'] and r['contribuicao_centavos']==r['receita_liquida_centavos']-r['custo_centavos']-r['perda_centavos'],'Identidades financeiras divergentes')
    exigir(all(soma('financeiro_mensal',k)==r[k] for k in ['volume_confirmado_centavos','volume_revertido_centavos','volume_liquido_centavos','receita_liquida_centavos','custo_centavos','perda_centavos','contribuicao_centavos']),'Financeiro mensal divergente')
    return 'Funil e contribuicao reconciliados em centavos'

def crm():
    exigir((soma('crm_elegibilidade','indices_selecionados'),soma('crm_elegibilidade','indices_maduros_30d'),soma('crm_equilibrio','tratamento'),soma('crm_equilibrio','controle'))==(1046,1038,519,519),'Universo de CRM divergente')
    exigir(len(dados['crm_simulacao'])==6 and all(x['criterio_financeiro_simulado']==0 and x['decisao_operacional']=='NAO_LIBERAR_SEM_VALIDACAO_REAL' for x in dados['crm_simulacao']),'Decisao simulada divergente')
    exigir(len(dados['crm_protecoes'])==6 and all(x['contatos_reais_executados']==x['violacoes_eligibilidade_teste']==0 and all(x[c] is None for c in ['reclamacoes_reais','descadastros_reais','entregas_reais','custo_real_centavos']) for x in dados['crm_protecoes']),'Protecoes divergentes')
    return 'Zero contatos; sem liberacao de piloto'

def modelo():
    a=[x for x in dados['ml_capacidade'] if x['amostra']=='TESTE' and x['capacidade_pct']==10]
    exigir(len(a)==1 and (a[0]['selecionados'],a[0]['positivos_modelo'],a[0]['positivos_recencia'])==(816,193,191),'Capacidade divergente')
    g=unico('ml_governanca')
    exigir(g['liberacao']=='BLOQUEADO_SEM_VALIDACAO_REAL' and g['recomendacao']=='PREFERIR_RECENCIA_COMO_REFERENCIA_DE_PRIORIZACAO' and g['ic95_inf_delta_precisao_pp']<0<g['ic95_sup_delta_precisao_pp'],'Governanca ou incerteza divergente')
    return '2 positivos adicionais; incerteza inclui zero; referencia recencia'

verificar('indicadores_financeiros',indicadores_financeiros)
verificar('restricoes_crm',crm)
verificar('restricoes_modelo',modelo)

# COMMAND ----------

aprovados=sum(x[1]=='APROVADO' for x in resultados)
pendentes=len(resultados)-aprovados
display(spark.createDataFrame(resultados,'verificacao STRING, status STRING, detalhe STRING'))
print(f'AUDITORIA PRE-PUBLICACAO: {"APROVADO_ESTRUTURAL" if pendentes==0 else "PENDENTE"} | Verificacoes: {len(resultados)} | Aprovadas: {aprovados} | Pendentes: {pendentes}')
print('Auditoria somente leitura. Nao acrescenta testes unicos aos 745 historicos. Nao autoriza publicacao, campanha ou uso operacional.')
print('Pendente de comparacao das fontes atuais e demais revisoes da fase 11; nao reexecutar a cadeia inteira por causa deste relatorio.')