#!/usr/bin/env python3
"""Fase 08B — geração reproduzível da interface HTML offline.
Uso: python 08B_gerar_interface.py CSV [--saida painel_pagamentos_v1.html]
Requer somente Python 3, o CSV original e interface_template.html.
Reconcilia conteúdo exportado; não consulta manifestos/tabelas Databricks.
"""
import argparse,csv,json,hashlib,math
from pathlib import Path
from collections import defaultdict
from types import SimpleNamespace

G=C=U=""
VERSAO='PAINEL_PAGAMENTOS_V1'
def h(t):return hashlib.sha256(t.encode('utf-8')).hexdigest()
def canon(obj):return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
CONTRATO={'autorizacoes_mensais': [['mes'],
                          ['mes',
                           'tentativas',
                           'aprovadas',
                           'recusadas',
                           'indeterminadas',
                           'retransmissoes',
                           'volume_tentativas_centavos',
                           'volume_aprovado_centavos',
                           'volume_recusado_centavos'],
                          12,
                          12],
 'coortes_mensais': [['mes_indice', 'decisao_indice'],
                     ['mes_indice',
                      'decisao_indice',
                      'clientes_indice',
                      'base_30d',
                      'imaturos_30d',
                      'recorrentes_30d',
                      'novas_confirmacoes_30d',
                      'base_reduzida'],
                     2,
                     22],
 'coortes_uso_anterior': [['faixa_uso_anterior', 'decisao_indice'],
                          ['faixa_uso_anterior',
                           'decisao_indice',
                           'clientes_indice',
                           'base_30d',
                           'imaturos_30d',
                           'recorrentes_30d',
                           'novas_confirmacoes_30d',
                           'base_reduzida'],
                          2,
                          6],
 'crm_dimensionamento': [['metrica', 'efeito_alvo'],
                         ['metrica',
                          'unidade',
                          'referencia_historica',
                          'mde_teorico',
                          'efeito_alvo',
                          'n_teorico_por_grupo',
                          'n_teorico_total',
                          'n_disponivel_por_grupo',
                          'amostra_suficiente_aprox',
                          'eventos_esperados_por_grupo',
                          'conclusao_planejamento'],
                         9,
                         9],
 'crm_elegibilidade': [['status_elegibilidade'],
                       ['status_elegibilidade',
                        'episodios',
                        'clientes_distintos',
                        'episodios_elegiveis',
                        'indices_selecionados',
                        'indices_maduros_30d'],
                       9,
                       9],
 'crm_equilibrio': [['estrato'],
                    ['estrato',
                     'clientes',
                     'tratamento',
                     'controle',
                     'valor_medio_tratamento_brl',
                     'valor_medio_controle_brl'],
                    4,
                    4],
 'crm_estratos': [['canal_crm_simulado', 'faixa_uso_anterior'],
                  ['canal_crm_simulado',
                   'faixa_uso_anterior',
                   'indices',
                   'indices_maduros_30d',
                   'indices_imaturos_30d'],
                  4,
                  4],
 'crm_historico': [['clientes'],
                   ['clientes',
                    'aprovacoes_7d',
                    'confirmacoes_7d',
                    'recorrentes_30d',
                    'contribuicao_30d_centavos'],
                   1,
                   1],
 'crm_protecoes': [['cenario'],
                   ['cenario',
                    'violacoes_eligibilidade_teste',
                    'contatos_reais_executados',
                    'reclamacoes_reais',
                    'descadastros_reais',
                    'entregas_reais',
                    'custo_real_centavos',
                    'escopo',
                    'liberacao'],
                   6,
                   6],
 'crm_sensibilidade': [['cenario', 'n_por_grupo'],
                       ['cenario',
                        'n_por_grupo',
                        'repeticoes',
                        'media_incremento_1000_brl',
                        'p025_incremento_1000_brl',
                        'p975_incremento_1000_brl',
                        'frequencia_ic_positivo',
                        'frequencia_criterio',
                        'interpretacao'],
                       10,
                       10],
 'crm_simulacao': [['cenario'],
                   ['cenario',
                    'resposta_bp',
                    'reversao_bp',
                    'perda_bp',
                    'custo_premissa_centavos',
                    'n_tratamento',
                    'n_controle',
                    'confirmados_t',
                    'confirmados_c',
                    'confirmacoes_extras_t',
                    'perdas_extras_t',
                    'incremento_1000_brl',
                    'ic95_inf_1000_brl',
                    'ic95_sup_1000_brl',
                    'incremento_esperado_modelo_1000_brl',
                    'resposta_equilibrio_pct',
                    'resposta_meta_pct',
                    'criterio_financeiro_simulado',
                    'decisao_operacional',
                    'limite_inferencia'],
                   6,
                   6],
 'episodios_mensais': [['mes'],
                       ['mes',
                        'episodios',
                        'tentativas_associadas',
                        'aprovados_inicio',
                        'recusados_inicio',
                        'indeterminados_inicio',
                        'base_24h',
                        'recuperados_24h',
                        'base_7d',
                        'recuperados_7d',
                        'confirmados_7d',
                        'sem_aprovacao_7d',
                        'sem_acompanhamento_7d',
                        'volume_episodios_centavos',
                        'volume_recusado_inicio_centavos',
                        'volume_sem_aprovacao_7d_centavos'],
                       12,
                       12],
 'financeiro_mensal': [['mes'],
                       ['mes',
                        'eventos',
                        'confirmacoes',
                        'reversoes',
                        'eventos_perda',
                        'volume_confirmado_centavos',
                        'volume_revertido_centavos',
                        'volume_liquido_centavos',
                        'receita_liquida_centavos',
                        'custo_centavos',
                        'perda_centavos',
                        'contribuicao_centavos'],
                       12,
                       12],
 'friccoes_canal': [['canal'],
                    ['canal',
                     'episodios',
                     'aprovados_inicio',
                     'recusados_inicio',
                     'indeterminados_inicio',
                     'decisoes_definidas',
                     'base_7d',
                     'recuperados_7d',
                     'confirmados_7d',
                     'sem_aprovacao_7d',
                     'volume_sem_aprovacao_7d_centavos',
                     'taxa_recusa_padronizada',
                     'meses_com_suporte'],
                    2,
                    2],
 'friccoes_horario_canal': [['canal', 'dia_semana', 'hora_inicio_utc'],
                            ['canal',
                             'dia_semana',
                             'hora_inicio_utc',
                             'episodios',
                             'decisoes_definidas',
                             'recusados_inicio',
                             'amostra_reduzida'],
                            56,
                            56],
 'friccoes_mensais_canal': [['mes', 'canal'],
                            ['mes',
                             'canal',
                             'episodios',
                             'aprovados_inicio',
                             'recusados_inicio',
                             'indeterminados_inicio',
                             'decisoes_definidas',
                             'base_7d',
                             'recuperados_7d',
                             'confirmados_7d',
                             'sem_aprovacao_7d',
                             'volume_sem_aprovacao_7d_centavos'],
                            24,
                            24],
 'friccoes_motivo_canal': [['canal', 'motivo_inicial'],
                           ['canal',
                            'motivo_inicial',
                            'motivo_investigavel',
                            'episodios_recusados',
                            'base_7d',
                            'recuperados_7d',
                            'confirmados_7d',
                            'sem_aprovacao_7d',
                            'volume_sem_aprovacao_7d_centavos',
                            'decisoes_definidas_canal'],
                           14,
                           14],
 'ml_capacidade': [['amostra', 'capacidade_pct'],
                   ['amostra',
                    'capacidade_pct',
                    'observacoes',
                    'positivos',
                    'selecionados',
                    'sobreposicao',
                    'positivos_modelo',
                    'positivos_recencia',
                    'delta_positivos',
                    'precisao_modelo',
                    'precisao_recencia',
                    'delta_precisao',
                    'cobertura_modelo',
                    'cobertura_recencia',
                    'lift_modelo',
                    'lift_recencia'],
                   6,
                   6],
 'ml_friccao': [['amostra', 'segmento_friccao'],
                ['amostra',
                 'segmento_friccao',
                 'observacoes',
                 'positivos',
                 'prevalencia',
                 'probabilidade_media',
                 'ap_modelo',
                 'ap_recencia',
                 'selecionados_modelo_10pct',
                 'selecionados_recencia_10pct',
                 'positivos_modelo_10pct',
                 'positivos_recencia_10pct'],
                6,
                6],
 'ml_governanca': [['modelo'],
                   ['modelo',
                    'recomendacao',
                    'liberacao',
                    'meses_alerta_calibracao',
                    'delta_positivos_10pct',
                    'delta_precisao_10pct',
                    'ic95_inf_delta_precisao_pp',
                    'ic95_sup_delta_precisao_pp',
                    'restricoes'],
                   1,
                   1],
 'ml_importancia': [['tipo', 'variavel_ou_familia'],
                    ['modelo',
                     'amostra',
                     'tipo',
                     'variavel_ou_familia',
                     'n_variaveis',
                     'repeticoes',
                     'ap_base',
                     'queda_ap_media',
                     'desvio_permutacoes',
                     'piora_brier_media'],
                    15,
                    15],
 'ml_incerteza': [['metrica'],
                  ['modelo', 'metrica', 'estimativa', 'ic95_inf', 'ic95_sup', 'clientes_distintos', 'replicas'],
                  4,
                  4],
 'ml_incerteza_capacidade': [['metrica'],
                             ['modelo',
                              'amostra',
                              'capacidade_pct',
                              'metrica',
                              'estimativa',
                              'ic95_inf',
                              'ic95_sup',
                              'clientes_distintos',
                              'replicas'],
                             2,
                             2],
 'ml_modelos': [['amostra', 'modelo'],
                ['amostra',
                 'modelo',
                 'selecionado',
                 'observacoes',
                 'positivos',
                 'prevalencia',
                 'probabilidade_media',
                 'ap',
                 'auc_roc',
                 'ks',
                 'brier',
                 'log_loss',
                 'selecionados_10pct',
                 'positivos_10pct',
                 'precisao_10pct',
                 'cobertura_10pct',
                 'lift_10pct'],
                6,
                7],
 'ml_monitoramento': [['data_ref'],
                      ['data_ref',
                       'amostra',
                       'modelo',
                       'observacoes',
                       'positivos',
                       'prevalencia',
                       'probabilidade_media',
                       'gap_calibracao',
                       'ece_10_faixas',
                       'ap_modelo',
                       'ap_recencia',
                       'delta_ap',
                       'auc_roc',
                       'brier_modelo',
                       'brier_recencia',
                       'melhoria_brier',
                       'status_calibracao',
                       'status_relativo'],
                      4,
                      4],
 'ml_psi': [['data_ref', 'variavel'],
            ['data_ref',
             'amostra',
             'variavel',
             'referencia',
             'n_referencia',
             'observacoes',
             'n_faixas',
             'psi',
             'status_psi'],
            54,
            54],
 'prioridades': [['regra_id'],
                 ['regra_id',
                  'motivo_inicial',
                  'frente',
                  'responsavel_proposto',
                  'acao_proposta',
                  'indicador_proposto',
                  'tratamento_crm',
                  'restricao',
                  'investigavel_esperado',
                  'posicao_na_frente',
                  'episodios_recusados',
                  'base_7d',
                  'recuperados_7d',
                  'confirmados_7d',
                  'sem_aprovacao_7d',
                  'clientes_sem_aprovacao_7d',
                  'volume_sem_aprovacao_7d_centavos',
                  'episodios_investigaveis',
                  'volume_investigavel_centavos',
                  'coorte_base_30d',
                  'coorte_recorrentes_30d',
                  'coorte_base_reduzida',
                  'nivel_evidencia',
                  'estimativa_esforco'],
                 7,
                 7],
 'resumo': [['tentativas'],
            ['tentativas',
             'aprovadas',
             'recusadas',
             'indeterminadas',
             'retransmissoes',
             'volume_tentativas_recusadas_centavos',
             'episodios',
             'aprovados_inicio',
             'recusados_inicio',
             'indeterminados_inicio',
             'base_7d',
             'recuperados_7d',
             'confirmados_7d',
             'sem_aprovacao_7d',
             'volume_recusado_inicio_centavos',
             'volume_sem_aprovacao_7d_centavos',
             'volume_confirmado_centavos',
             'volume_revertido_centavos',
             'volume_liquido_centavos',
             'receita_liquida_centavos',
             'custo_centavos',
             'perda_centavos',
             'contribuicao_centavos',
             'volume_investigavel_centavos',
             'episodios_investigaveis'],
            1,
            1],
 'segmentos': [['segmento'],
               ['segmento',
                'clientes',
                'episodios',
                'frequencia_2025',
                'frequencia_90d',
                'friccoes_investigaveis_90d',
                'volume_investigavel_90d_centavos',
                'volume_liquido_centavos',
                'receita_liquida_centavos',
                'custo_centavos',
                'perda_centavos',
                'contribuicao_centavos',
                'recencia_media_dias'],
               8,
               8]}

META=set('versao projeto natureza periodo_inicio periodo_fim_exclusivo fuso clientes tentativas episodios verificacoes_rastreadas_ate_fase7 verificacoes_gold_revalidadas tabelas_gold_origem contatos_reais limite moeda unidade_monetaria_padrao'.split())
COLUNAS=['versao','secao','ordem','registro_json','sha256_registro','sha256_pacote']
def exigir(ok,msg):
    if not ok: raise ValueError(msg)
def validar(arquivo):
    with open(arquivo,encoding='utf-8-sig',newline='') as f:
        rd=csv.DictReader(f)
        exigir(rd.fieldnames==COLUNAS,'Colunas inesperadas')
        rows=list(rd)
    exigir(0<len(rows)<500,'Quantidade inválida')
    exigir(all(None not in row and set(row)==set(COLUNAS) and all(v is not None for v in row.values()) for row in rows),'Linha CSV inválida')
    exigir(all(row['versao']==VERSAO for row in rows),'Versão desconhecida')
    rows.sort(key=lambda r:(r['secao'],int(r['ordem'])))
    exigir(all(h(r['registro_json'])==r['sha256_registro'] for r in rows),'Hash de registro não confere')
    digest=h(VERSAO+'\n'+'\n'.join(f"{r['secao']}|{int(r['ordem'])}|{r['sha256_registro']}" for r in rows))
    exigir({r['sha256_pacote'] for r in rows}=={digest},'Hash global não confere')
    dados=defaultdict(list)
    for r in rows:
        exigir(r['ordem']==str(len(dados[r['secao']])+1),'Ordem não contígua')
        obj=json.loads(r['registro_json'])
        exigir(isinstance(obj,dict) and canon(obj)==r['registro_json'],'JSON não canônico')
        dados[r['secao']].append(obj)
    exigir(set(dados)==set(CONTRATO)|{'metadados'},'Seções incompatíveis')
    exigir(len(dados['metadados'])==1 and set(dados['metadados'][0])==META,'Metadados incompatíveis')
    exigir(dados['metadados'][0]['versao']==VERSAO and dados['metadados'][0]['natureza']=='DADOS_SINTETICOS_SEM_CAMPANHA_REAL' and dados['metadados'][0]['fuso']=='UTC' and dados['metadados'][0]['periodo_inicio']=='2025-01-01' and dados['metadados'][0]['periodo_fim_exclusivo']=='2026-01-01' and dados['metadados'][0]['clientes']==5000 and dados['metadados'][0]['contatos_reais']==0,'Metadados divergentes')
    for z,(keys,cols,lo,hi) in CONTRATO.items():
        l=dados[z]
        exigir(lo<=len(l)<=hi and all(set(x)==set(cols) for x in l),'Contrato de '+z)
        exigir(all(all(x[k] is not None for k in keys) for x in l) and len({tuple(x[k] for k in keys) for x in l})==len(l),'Chave de '+z)
    total=reconciliar(dados)
    return dict(dados),digest,rows,total

def reconciliar(dados):
    RUN='offline'
    specs={k:(None,v[0],v[1],v[2],v[3]) for k,v in CONTRATO.items()}
    mod=SimpleNamespace(modelo='04_ARVORES_GRADIENTE')
    checks=[]
    def check(nome,ok):checks.append((RUN,nome,1 if bool(ok) else 0,1,'APROVADO' if bool(ok) else 'REPROVADO'))
    def soma(secao,campo):return sum(r[campo] for r in dados[secao])
    def unico(secao):assert len(dados[secao])==1;return dados[secao][0]
    r=unico('resumo')
    check('metadados_cadeia_declarada',dados['metadados'][0]['verificacoes_gold_revalidadas']==492 and dados['metadados'][0]['tabelas_gold_origem']==44 and dados['metadados'][0]['verificacoes_rastreadas_ate_fase7']==693)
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
    check('ml_bloqueio',gm['liberacao']=='BLOQUEADO_SEM_VALIDACAO_REAL' and gm['recomendacao']=='PREFERIR_RECENCIA_COMO_REFERENCIA_DE_PRIORIZACAO' and gm['modelo']==mod.modelo)
    check('ml_delta_capacidade',any(x['amostra']=='TESTE' and x['capacidade_pct']==10 and x['delta_positivos']==gm['delta_positivos_10pct'] and abs(x['delta_precisao']-gm['delta_precisao_10pct'])<1e-12 for x in dados['ml_capacidade']))
    check('contrato_secoes',len(dados)==len(specs)+1 and all(set(x)==set(specs[z][2]) for z in specs for x in dados[z]))
    # Defesa em profundidade: nenhuma chave de entidade, executável, contato, data pessoal ou binário.
    proibidos={'cliente_id','cartao_id','episodio_id','tentativa_id','estabelecimento_id','execucao_id','artefato','email','telefone','cpf','nome_cliente','endereco','chave_sorteio'}
    check('sem_identificadores_individuais',all(not set(x)&proibidos for v in dados.values() for x in v))
    check('campos_monetarios_centavos',all(isinstance(v,int) and not isinstance(v,bool) for l in dados.values() for x in l for k,v in x.items() if k.endswith('_centavos') and v is not None))
    check('json_finito',all(isinstance(canon(x),str) for l in dados.values() for x in l))
    exigir(all(x[-1]=='APROVADO' for x in checks),str([x[1] for x in checks if x[-1]!='APROVADO']))

    return len(checks)

def gerar(origem,saida,template):
    dados,digest,rows,total=validar(origem)
    pacote={'linhas':[[r['secao'],int(r['ordem']),r['registro_json'],r['sha256_registro']] for r in rows],'hash':digest,'registros':len(rows),'secoes':len(dados),'reconciliacoes_offline':total,'versao':VERSAO}
    carga=canon(pacote).replace('<','\\u003c').replace('>','\\u003e').replace('&','\\u0026')
    html=Path(template).read_text(encoding='utf-8')
    exigir(html.count('/*__PACOTE__*/')==1,'Marcador do template inválido')
    Path(saida).write_text(html.replace('/*__PACOTE__*/',carga),encoding='utf-8')
    print(f'08B | INTEGRIDADE CONFERIDA | {len(rows)} registros | {len(dados)} seções | {total} reconciliações de conteúdo | SHA-256 {digest}')
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('csv')
    p.add_argument('--saida',default='painel_pagamentos_v1.html')
    p.add_argument('--template',default=str(Path(__file__).with_name('interface_template.html')))
    args=p.parse_args()
    gerar(args.csv,args.saida,args.template)
