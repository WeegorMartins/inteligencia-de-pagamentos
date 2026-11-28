import fs from 'node:fs/promises';
import { Workbook, SpreadsheetFile } from '@oai/artifact-tool';
import assert from 'node:assert/strict';

const dir=process.argv[2];
const source=JSON.parse(await fs.readFile(dir+'/evidencias_financeiras.json','utf8'));
const wb=Workbook.create();
const m=wb.worksheets.add('Impacto financeiro');
const s=wb.worksheets.add('Sensibilidade');
const e=wb.worksheets.add('Evidências');
const navy='#142A43', blue='#284B70', ink='#18314B', muted='#65788C', pale='#EDF2F7', gold='#FCF2D9', red='#F9E9E9', teal='#DCEDE7', white='#FFFFFF';
const money='"R$" #,##0.00;[Red]("R$" #,##0.00);"R$" 0.00';
const pct='0.00%;[Red](0.00%);0.00%';
const num='#,##0';
const rg=(sh,a)=>sh.getRange(a);
const val=(sh,a,v)=>rg(sh,a).values=[[v]];
const fx=(sh,a,v)=>rg(sh,a).formulas=[[v]];
const moneyAt=(sh,a)=>rg(sh,a).setNumberFormat(money);
const percentAt=(sh,a)=>rg(sh,a).setNumberFormat(pct);
const style=(sh,a,c)=>rg(sh,a).format=c;
const font=(sh,a,o)=>rg(sh,a).format.font={name:'Arial',size:10,color:ink,...o};
const merged=(sh,a,v)=>{rg(sh,a).merge(); val(sh,a.split(':')[0],v);};
const row=(sh,n,h)=>rg(sh,'A'+n+':J'+n).format.rowHeight=h;
function base(sh,range,widths,color){
  sh.showGridLines=false;sh.tabColor=color;
  style(sh,range,{font:{name:'Arial',size:10,color:ink},fill:white,verticalAlignment:'center',rowHeight:20});
  Object.entries(widths).forEach(([c,w])=>rg(sh,c+':'+c).format.columnWidthPx=w);
}
function band(sh,a,v){style(sh,a,{fill:navy,font:{name:'Arial',size:10,bold:true,color:white},verticalAlignment:'center',rowHeight:24}); val(sh,a.split(':')[0],v);}
function heading(sh,a,v){merged(sh,a,v);font(sh,a,{bold:true,size:15,color:navy});rg(sh,a).format.rowHeight=30;}
function note(sh,a,v){merged(sh,a,v);font(sh,a,{color:muted,italic:true});rg(sh,a).format.wrapText=true;}
function tableHead(sh,a){style(sh,a,{fill:blue,font:{name:'Arial',size:10,bold:true,color:white},horizontalAlignment:'center',verticalAlignment:'center',wrapText:true,rowHeight:34});}
function stripes(sh,a,b,cols){for(let r=a;r<=b;r++)if(r%2===0)rg(sh,cols[0]+r+':'+cols[1]+r).format.fill=pale;}
function section(sh,a,v){band(sh,a,v);}
function emphasis(sh,a){rg(sh,a).format.fill=pale;font(sh,a,{bold:true});rg(sh,a).format.borders={bottom:{style:'thin',color:'#A9B9CA'}};}

// Source sheet: six original scenarios, sample counts and 10 sensitivity rows.
base(e,'A1:J47',{A:340,B:148,C:112,D:112,E:126,F:142,G:142,H:132,I:132,J:106},'#8195AC');
heading(e,'A2:J2','Evidências | pacote analítico 08A');
note(e,'A3:J3','Retrato exportado do Databricks · jan–dez 2025, UTC · dados sintéticos · sem intervenção real.');
row(e,3,25);
section(e,'A5:J5','01  |  SIMULAÇÃO CRM · 06C · resultados preservados');
rg(e,'A6:J6').values=[['Cenário','Resposta condicional','Reversão','Perda integral','Custo por índice','Esperado / mil','Realização / mil','IC95% inf.','IC95% sup.','Critério atingido']];
tableHead(e,'A6:J6');
const names=['00  Placebo histórico','01  Sem resposta','02  Resposta 3%','03  Resposta 10%','04  Resposta 25%','05  Estresse de perdas'];
const original=source.crm_simulacao;
rg(e,'A7:J12').values=original.map((x,i)=>[names[i],x.resposta_bp/10000,x.reversao_bp/10000,x.perda_bp/10000,x.custo_premissa_centavos/100,x.incremento_esperado_modelo_1000_brl,x.incremento_1000_brl,x.ic95_inf_1000_brl,x.ic95_sup_1000_brl,x.criterio_financeiro_simulado]);
stripes(e,7,12,['A','J']);percentAt(e,'B7:D12');moneyAt(e,'E7:I12');rg(e,'J7:J12').setNumberFormat('0');
note(e,'A13:J13','Esperado = valor matemático do modelo; realização e IC são sintéticos. Critério = saldo realizado > R$ 250/mil e limite inferior > zero.');row(e,13,30);
section(e,'A15:J15','02  |  BASE HISTÓRICA E LIMITES DO PROTOCOLO');
const h=source.crm_historico[0], elig=source.crm_elegibilidade.find(x=>x.status_elegibilidade==='11_ELEGIVEL_SIMULACAO'), rs=source.resumo[0];
const evid=[
 ['Clientes sintéticos na base',source.metadados[0].clientes,'metadados.clientes'],
 ['Índices selecionados pela política hipotética',elig.indices_selecionados,'crm_elegibilidade.indices_selecionados'],
 ['Índices maduros de 30 dias',h.clientes,'crm_historico.clientes'],
 ['Tratamento na atribuição retrospectiva',original[4].n_tratamento,'crm_simulacao.n_tratamento'],
 ['Controle na atribuição retrospectiva',original[4].n_controle,'crm_simulacao.n_controle'],
 ['Confirmações espontâneas em 7 dias',h.confirmacoes_7d,'crm_historico.confirmacoes_7d'],
 ['Contribuição histórica índice 30d (BRL)',h.contribuicao_30d_centavos/100,'crm_historico.contribuicao_30d_centavos ÷ 100'],
 ['Meta gerencial por índice (BRL)',.25,'06C: META_CENTAVOS = 25; hipótese'],
 ['Volume sem aprovação madura 7d (BRL)',rs.volume_sem_aprovacao_7d_centavos/100,'resumo.volume_sem_aprovacao_7d_centavos ÷ 100'],
 ['Volume investigável (BRL)',rs.volume_investigavel_centavos/100,'resumo.volume_investigavel_centavos ÷ 100'],
 ['Contribuição líquida observada (BRL)',rs.contribuicao_centavos/100,'resumo.contribuicao_centavos ÷ 100'],
 ['Contatos reais executados',source.metadados[0].contatos_reais,'metadados.contatos_reais']
];
for(let i=0;i<evid.length;i++){const r=16+i;val(e,'A'+r,evid[i][0]);val(e,'B'+r,evid[i][1]);merged(e,'C'+r+':J'+r,evid[i][2]);}
rg(e,'B16:B21').setNumberFormat(num);moneyAt(e,'B22:B26');rg(e,'B27').setNumberFormat(num);stripes(e,16,27,['A','J']);
section(e,'A29:J29','03  |  REAMOSTRAGEM · 500 réplicas por configuração');
rg(e,'A30:H30').values=[['Cenário','N por grupo','Réplicas','Saldo médio / mil','IC positivo','Critério','Percentil 2,5%','Percentil 97,5%']];tableHead(e,'A30:H30');
rg(e,'A31:H40').values=source.crm_sensibilidade.map(x=>[names[Number(x.cenario.slice(0,2))],x.n_por_grupo,x.repeticoes,x.media_incremento_1000_brl,x.frequencia_ic_positivo,x.frequencia_criterio,x.p025_incremento_1000_brl,x.p975_incremento_1000_brl]);
stripes(e,31,40,['A','H']);moneyAt(e,'D31:D40');percentAt(e,'E31:F40');moneyAt(e,'G31:H40');
note(e,'A41:J41','Configuração de 1.038 por grupo é reamostragem sintética, não nova coorte observada. Frequências não são poder validado nem probabilidade de sucesso real.');row(e,41,25);
section(e,'A43:J43','04  |  RASTREABILIDADE');
merged(e,'A44:J44','SHA-256 do pacote: '+source.digest);
merged(e,'A45:J45','Fonte: 08A_pacote_interface_executiva (1).csv · seções crm_simulacao, crm_sensibilidade, crm_historico, crm_elegibilidade, resumo e metadados.');
note(e,'A46:J46','Conversões: pontos-base ÷ 10.000; centavos ÷ 100. O hash garante integridade lógica do retrato, não autenticidade externa.');row(e,46,25);
e.freezePanes.freezeRows(6);

// Active model: editable assumptions for one cohort, with source-calibrated economics.
base(m,'A1:G41',{A:322,B:144,C:381,D:20,E:318,F:155,G:118},navy);
heading(m,'A2:G2','Impacto financeiro | recuperação de pagamentos');
note(m,'A3:G3','Modelo econômico de uma coorte · dados sintéticos · valores em reais (BRL) · fase 9.');
row(m,3,24);
merged(m,'A5:G5','DECISÃO DE GOVERNANÇA   ·   NÃO LIBERAR PILOTO CRM');
style(m,'A5:G5',{fill:red,font:{name:'Arial',size:11,bold:true,color:'#9F3B41'},rowHeight:29,verticalAlignment:'center'});
note(m,'A6:G6','O modelo é paramétrico, não uma previsão de campanha. Alterar hipóteses não altera a decisão operacional. Nenhum contato real.');row(m,6,27);
section(m,'A8:C8','01  |  PREMISSAS EDITÁVEIS · células âmbar');section(m,'E8:G8','02  |  RESULTADOS DO CENÁRIO SELECIONADO');
const assumptions=[
 ['Índices atribuídos ao tratamento',519,'De 1 a 519; uma coorte, sem anualização.'],
 ['Resposta adicional condicional',.25,'Entre episódios sem aprovação em 30 dias.'],
 ['Perda integral nas confirmações extras',.002,'Reversão de 2,5% permanece fixa.'],
 ['Custo variável por índice atribuído',.20,'Por atribuição, não por entrega.'],
 ['Custo fixo incremental total da coorte',0,'Zero = não orçado; informe custo de implementação.'],
 ['Meta líquida por índice',.25,'Meta de gerência: R$ 250 por mil no protocolo.']
];
for(let i=0;i<assumptions.length;i++){const r=9+i;rg(m,'A'+r+':C'+r).values=[assumptions[i]];}
rg(m,'B9:B14').format.fill=gold;font(m,'B9:B14',{color:'#1756A0',bold:true});font(m,'C9:C14',{color:muted});
rg(m,'B9').setNumberFormat(num);percentAt(m,'B10:B11');moneyAt(m,'B12:B14');
val(m,'A15','Validação das premissas');
fx(m,'B15','=IF(COUNT(B9:B14)<>6,"INVÁLIDAS",IF(AND(B9>=1,B9<=\'Evidências\'!B19,B9=INT(B9),B10>=0,B10<=1,B11>=0,B11<=1-\'Evidências\'!C11,B12>=0,B13>=0,B14>=0),"VÁLIDAS","INVÁLIDAS"))');
font(m,'B15',{bold:true});rg(m,'B15').format.fill=pale;
val(m,'C15','Premissas inválidas interrompem o cálculo.');
const outputs=[
 [9,'Saldo líquido esperado / mil índices','=B27',money],
 [10,'Saldo esperado da coorte','=B28',money],
 [11,'Custo total da coorte','=B29',money],
 [12,'Resposta de equilíbrio','=B30',pct],
 [13,'Resposta para atingir a meta','=B31',pct],
 [14,'Folga para a meta / mil','=IF(B15="VÁLIDAS",B27-B14*1000,"n.d.")',money]
];
for(const [r,label,f,fmt] of outputs){val(m,'E'+r,label);fx(m,'F'+r,f);rg(m,'F'+r).setNumberFormat(fmt);if(r===9||r===10){emphasis(m,'E'+r+':G'+r);font(m,'F'+r,{bold:true,size:12});}}
val(m,'G9','BRL / mil');val(m,'G10','BRL / coorte');val(m,'G11','BRL / coorte');val(m,'G12','% condicional');val(m,'G13','% condicional');val(m,'G14','BRL / mil');font(m,'G9:G14',{color:muted,size:9});
val(m,'E15','Leitura exclusivamente econômica');
rg(m,'F15:G15').merge();fx(m,'F15','=IF(B15<>"VÁLIDAS","Premissas inválidas",IF(B27<0,"Saldo negativo",IF(B27<=B14*1000,"Abaixo ou na meta","Acima da meta — não libera")))');font(m,'F15:G15',{bold:true,color:'#9F3B41'});
section(m,'A17:C17','03  |  FORMAÇÃO DA CONTRIBUIÇÃO · por mil índices');
section(m,'E17:G17','04  |  CENÁRIOS ORIGINAIS · VALOR ESPERADO / MIL');
const builds=[
 [18,'Coeficiente líquido — perda de referência',"=('Evidências'!F11+'Evidências'!E11*1000)/'Evidências'!B11",'Calibrado em 25% resposta e perda de 0,2%.'],
 [19,'Coeficiente líquido — perda de estresse',"=('Evidências'!F12+'Evidências'!E12*1000)/'Evidências'!B12",'Calibrado em 25% resposta e perda de 1,0%.'],
 [20,'Exposição bruta a perda integral',"=(B18-B19)/('Evidências'!D12-'Evidências'!D11)",'Exposição por mil em resposta condicional de 100%.'],
 [21,'Margem antes de perdas integrais',"=B18+B20*'Evidências'!D11",'Já líquida de reversão e custos financeiros.'],
 [22,'Margem adicional antes de perdas','=IF(B15="VÁLIDAS",B10*B21,"n.d.")','Resposta × margem sem perda integral.'],
 [23,'(-) Perdas integrais esperadas','=IF(B15="VÁLIDAS",B10*B11*B20,"n.d.")','Resposta × taxa de perda × exposição.'],
 [24,'Contribuição adicional após perdas','=IF(B15="VÁLIDAS",B22-B23,"n.d.")','Contribuição antes de custo de intervenção.'],
 [25,'(-) Custo variável de intervenção','=IF(B15="VÁLIDAS",B12*1000,"n.d.")','Custo por índice × 1.000.'],
 [26,'(-) Custo fixo alocado','=IF(B15="VÁLIDAS",B13/B9*1000,"n.d.")','Custo fixo da coorte rateado por mil índices.'],
 [27,'Saldo líquido esperado por 1.000','=IF(B15="VÁLIDAS",B24-B25-B26,"n.d.")','Saldo incremental, não receita ou volume.'],
 [28,'Saldo líquido esperado da coorte','=IF(B15="VÁLIDAS",B27*B9/1000,"n.d.")','Normalização aplicada somente a esta coorte.'],
 [29,'Custo total de intervenção da coorte','=IF(B15="VÁLIDAS",B9*B12+B13,"n.d.")','Custos de intervenção; financeiro já na margem.'],
 [30,'Resposta de equilíbrio','=IF(B15<>"VÁLIDAS","n.d.",IF(B21-B11*B20<=0,"Inviável", (B25+B26)/(B21-B11*B20)))','Acima de 100% = não alcançável.'],
 [31,'Resposta necessária para a meta','=IF(B15<>"VÁLIDAS","n.d.",IF(B21-B11*B20<=0,"Inviável",(B25+B26+B14*1000)/(B21-B11*B20)))','Acima de 100% = não alcançável.'],
 [32,'Perda máxima para equilíbrio','=IF(B15<>"VÁLIDAS","n.d.",IF(B10=0,"n.a.",(B21-(B25+B26)/B10)/B20))','Negativa = nem ausência de perda resolve.'],
 [33,'Orçamento fixo máximo para equilíbrio','=IF(B15="VÁLIDAS",(B24-B25)*B9/1000,"n.d.")','Negativo = nem custo fixo zero resolve.']
];
for(const [r,label,f,comment] of builds){val(m,'A'+r,label);fx(m,'B'+r,f);val(m,'C'+r,comment);if(r%2===0)rg(m,'A'+r+':C'+r).format.fill=pale;}
font(m,'C18:C33',{color:muted});moneyAt(m,'B18:B29');percentAt(m,'B30:B32');moneyAt(m,'B33');
for(const r of [24,27,28,29,33])emphasis(m,'A'+r+':C'+r);
rg(m,'E18:G18').values=[['Cenário','Esperado','Critério 06C']];tableHead(m,'E18:G18');
for(let i=0;i<6;i++){let r=19+i;val(m,'E'+r,names[i]);fx(m,'F'+r,"='Evidências'!F"+(7+i));fx(m,'G'+r,"=IF('Evidências'!J"+(7+i)+'=1,"Atingiu","Não atingiu")');}
moneyAt(m,'F19:F24');stripes(m,19,24,['E','G']);
merged(m,'E26:G26','Análise do cenário original de 25%');font(m,'E26:G26',{bold:true});
merged(m,'E27:G28','Expectativa positiva, mas inferior à meta. O estresse de perda integral torna o saldo negativo.');rg(m,'E27:G28').format.wrapText=true;font(m,'E27:G28',{color:muted});
merged(m,'E30:G30','Escopo e limite de decisão');font(m,'E30:G30',{bold:true});
merged(m,'E31:G33','Não usar R$ 2,18 mi investigáveis como base de receita recuperável. O modelo usa somente o ensaio CRM com 519 índices tratados. Sem dados reais de custos, entregas, perdas ou permissões.');rg(m,'E31:G33').format.wrapText=true;font(m,'E31:G33',{color:muted});
section(m,'A35:G35','05  |  DECISÕES E CONDIÇÕES PARA EVOLUÇÃO');
const decisions=[
 'Finanças · validar tarifa, custos fixos/variáveis, perdas tardias e contribuição mínima antes de financiar intervenção.',
 'Produto e Segurança · confirmar jornada oficial de desbloqueio e manter supressões; investigar autenticação separadamente.',
 'CRM e Privacidade · validar preferências, permissão, entregabilidade, descadastro, reclamações e revalidação no envio.',
 'Dados · desenhar teste prospectivo com poder adequado, intenção de tratar e critérios econômicos e de segurança predefinidos.'
];
for(let i=0;i<decisions.length;i++){merged(m,'A'+(36+i)+':G'+(36+i),decisions[i]);font(m,'A'+(36+i)+':G'+(36+i),{color:ink});row(m,36+i,24);}
note(m,'A41:G41','Método: relação linear do 06C; receita 1,2%, custo financeiro 0,25% + R$ 0,08, reversão 2,5% e composição originais fixos. Não representa mercado; custo fixo é hipótese adicional.');row(m,41,31);

// Sensitivity matrix: explicit two-dimensional model, dynamic current intervention costs.
base(s,'A1:H27',{A:196,B:142,C:142,D:142,E:142,F:142,G:142,H:142},'#46688D');
heading(s,'A2:H2','Sensibilidade | resposta × perdas integrais');
note(s,'A3:H3','Saldo líquido incremental esperado (BRL por 1.000 índices). Custo variável e custo fixo vêm das premissas ativas.');row(s,3,25);
merged(s,'A4:H4','NÃO LIBERAR · a matriz não demonstra efeito causal, não estima probabilidade real e não autoriza operação.');style(s,'A4:H4',{fill:red,font:{name:'Arial',size:10,bold:true,color:'#9F3B41'},rowHeight:27,verticalAlignment:'center'});
val(s,'A6','Custo variável / índice');fx(s,'B6',"='Impacto financeiro'!B12");moneyAt(s,'B6');
val(s,'C6','Custo fixo total');fx(s,'D6',"='Impacto financeiro'!B13");moneyAt(s,'D6');
val(s,'E6','Índices da coorte');fx(s,'F6',"='Impacto financeiro'!B9");rg(s,'F6').setNumberFormat(num);
val(s,'G6','Meta / mil');fx(s,'H6',"='Impacto financeiro'!B14*1000");moneyAt(s,'H6');
section(s,'A8:H8','RESPOSTA CONDICIONAL × PROBABILIDADE DE PERDA INTEGRAL NAS CONFIRMAÇÕES EXTRAS');
rg(s,'A9:H9').values=[['Resposta ↓ / perda →',0,.001,.002,.003,.005,.0075,.01]];tableHead(s,'A9:H9');percentAt(s,'B9:H9');
const rates=[0,.03,.10,.15,.25,.40,.50,.75,1];
for(let i=0;i<rates.length;i++){
 const r=10+i;val(s,'A'+r,rates[i]);
 for(const c of 'BCDEFGH')fx(s,c+r,`=IF('Impacto financeiro'!$B$15<>"VÁLIDAS","n.d.",$A${r}*('Impacto financeiro'!$B$21-${c}$9*'Impacto financeiro'!$B$20)-'Impacto financeiro'!$B$25-'Impacto financeiro'!$B$26)`);
}
percentAt(s,'A10:A18');moneyAt(s,'B10:H18');style(s,'A10:A18',{fill:pale,font:{name:'Arial',bold:true,color:ink},rowHeight:26,verticalAlignment:'center'});percentAt(s,'A10:A18');
rg(s,'B10:H18').format.fill=gold;
rg(s,'B10:H18').conditionalFormats.addCustom('AND(ISNUMBER(B10),B10<0)',{fill:red,font:{color:'#9F3B41'}});
rg(s,'B10:H18').conditionalFormats.addCustom('AND(ISNUMBER(B10),B10>$H$6)',{fill:teal,font:{color:'#17654F'}});
val(s,'A20','Negativo');rg(s,'A20').format.fill=red;val(s,'B20','0 até meta');rg(s,'B20').format.fill=gold;val(s,'C20','Acima da meta');rg(s,'C20').format.fill=teal;
section(s,'A22:H22','LEITURA E LIMITES');
note(s,'A23:H24','A matriz mantém constantes as hipóteses de tarifa, custo financeiro e reversão de 2,5%. As linhas e colunas extremas são ensaios, não estimativas de mercado.');row(s,23,23);row(s,24,23);
note(s,'A25:H26','A alteração de custo fixo é um teste de orçamento por coorte. Não extrapolar para o ano nem para os 5.000 clientes; a elegibilidade e a exposição podem mudar.');row(s,25,23);row(s,26,23);

// Independent checks on the original parameters, then restore default.
function read(sh,a){return rg(sh,a).values[0][0];}
function near(a,b,eps=1e-7){assert.ok(typeof a==='number'&&Math.abs(a-b)<eps,`Esperava ${b}, obtive ${a}`);}
function calc(){wb.recalculate();}
calc();
near(read(m,'B27'),original[4].incremento_esperado_modelo_1000_brl);
near(read(m,'B30'),original[4].resposta_equilibrio_pct/100);
near(read(m,'B31'),original[4].resposta_meta_pct/100);
near(read(m,'B28'),original[4].incremento_esperado_modelo_1000_brl*519/1000);
near(read(m,'B29'),519*.20);
for(const x of original.slice(1)){
  val(m,'B10',x.resposta_bp/10000);val(m,'B11',x.perda_bp/10000);calc();
  near(read(m,'B27'),x.incremento_esperado_modelo_1000_brl);
}
assert.equal(read(m,'B30'),'Inviável');
val(m,'B10',.25);val(m,'B11',.002);val(m,'B13',100);calc();
near(read(m,'B28'),original[4].incremento_esperado_modelo_1000_brl*519/1000-100);
near(read(s,'D14'),read(m,'B27'));
val(m,'B9',520);calc();assert.equal(read(m,'B15'),'INVÁLIDAS');assert.equal(read(m,'B27'),'n.d.');assert.equal(read(s,'D14'),'n.d.');
val(m,'B9',519);val(m,'B13',0);val(m,'B10',0);val(m,'B12',0);calc();
near(read(m,'B27'),0);assert.equal(read(m,'B32'),'n.a.');
val(m,'B11',.99);calc();assert.equal(read(m,'B15'),'INVÁLIDAS');assert.equal(read(m,'B27'),'n.d.');
val(m,'B11',.002);val(m,'B12',.20);val(m,'B10',.25);calc();
near(read(s,'D14'),original[4].incremento_esperado_modelo_1000_brl);
near(read(s,'H14'),original[5].incremento_esperado_modelo_1000_brl);
assert.equal(read(m,'F15'),'Abaixo ou na meta');
const errors=new Set(['#REF!','#DIV/0!','#VALUE!','#N/A','#NAME?','#NUM!','#NULL!','#SPILL!']);
for(const sh of [m,s,e]) for(const cells of sh.getUsedRange().values) for(const x of cells) assert.ok(!errors.has(x),`Erro em ${sh.name}: ${x}`);
console.log('Modelo conferido: cenários 06C, equilíbrio, meta, impacto custo fixo, limite da coorte, matriz e ausência de erros.');
for(const [sh,range,name] of [[m,'A1:G33','modelo'],[m,'A35:G41','governanca'],[s,'A1:H26','sensibilidade'],[e,'A1:J27','evidencias'],[e,'A29:J46','reamostragem']]){
  const img=await wb.render({sheetName:sh.name,range,scale:1,format:'png'});
  await fs.writeFile(dir+'/'+name+'.png',new Uint8Array(await img.arrayBuffer()));
}
const xlsx=await SpreadsheetFile.exportXlsx(wb);
await xlsx.save(dir+'/09A_modelo_economico_pagamentos.xlsx');
