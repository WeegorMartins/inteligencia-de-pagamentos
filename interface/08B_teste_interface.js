const fs=require('fs'),vm=require('vm'),assert=require('assert');
const html=fs.readFileSync('painel_pagamentos_v1.html','utf8'),pkg=html.match(/<script type="application\/json" id="pacote">([\s\S]*?)<\/script>/)[1],src=html.match(/<script>\n([\s\S]*?)<\/script>/)[1];
const nodes={};function node(id){return nodes[id]??=( {id,innerHTML:'',textContent:'',attrs:{},value:'',focus(){},setAttribute(k,v){this.attrs[k]=v},removeAttribute(k){delete this.attrs[k]},querySelectorAll(){return buttons},addEventListener(t,fn){this['on'+t]=fn}});}
const buttons=Array.from({length:8},(_,i)=>({dataset:{page:String(i)},attrs:{},setAttribute(k,v){this.attrs[k]=v},removeAttribute(k){delete this.attrs[k]}}));
node('pacote').textContent=pkg;
const ctx=vm.createContext({document:{getElementById:node},window:{scrollTo(){},scrollY:0},console,TextEncoder});
vm.runInContext(src,ctx);
const out=[]; let n=0;
const checks=(i,desc)=>{const markup=nodes.page.innerHTML;assert(markup.includes('<h1>'));assert(!/\b(?:NaN|undefined|Infinity)\b/.test(markup),desc);assert.equal(buttons.filter(b=>b.attrs['aria-current']==='page').length,1);assert.equal(buttons[i].attrs['aria-current'],'page');assert(!/<(iframe|img|script|link)\b/i.test(markup));assert(!/on(?:click|load|error)=/i.test(markup));assert(!/width:(?:NaN|Infinity)%/.test(markup));n++;out.push({page:i,state:desc,markup});};
let ctl={1:{paymentMonth:['2025-01','2025-12','ALL'],paymentChannel:['ONLINE','PRESENCIAL','ALL'],hourChannel:['PRESENCIAL','ONLINE']},2:{cohortDecision:['RECUSADA','APROVADA','ALL']},3:{priority:['SEGURANCA','RESTRICAO_FINANCEIRA','ORIENTACAO_CRM','PRODUTO_OPERACOES','ALL']},4:{dimMetric:['RECORRENCIA_30D','CONTRIBUICAO_LIQUIDA_30D','CONFIRMACAO_7D']},5:{finMonth:['2025-01','2025-12','ALL'],scenario:['00_PLACEBO_HISTORICO','01_SEM_RESPOSTA','02_RESPOSTA_3PCT','03_RESPOSTA_10PCT','04_RESPOSTA_25PCT','05_RESPOSTA_25PCT_PERDA_ESTRESSE']},6:{mlSample:['VALIDACAO','TESTE'],capacity:['5','20','10'],importance:['INDIVIDUAL','FAMILIA'],psiMonth:['2025-09-01','2025-10-01','2025-11-01','2025-12-01']}};
for(let i=0;i<8;i++){nodes.nav.onclick({target:{closest:()=>buttons[i]}});checks(i,'inicial');for(const [id,vals] of Object.entries(ctl[i]??{})){for(const v of vals){nodes.page.onchange({target:{tagName:'SELECT',id,value:v}});assert(nodes.page.innerHTML.includes('value="'+v+'" selected'));checks(i,id+'='+v)}}}
// Additional pairwise tests for payment month/channel and ML sample/capacity
for(const [i,ids] of [[1,['paymentMonth','paymentChannel']],[6,['mlSample','capacity']]]){nodes.nav.onclick({target:{closest:()=>buttons[i]}});for(const v of ctl[i][ids[0]])for(const w of ctl[i][ids[1]]){nodes.page.onchange({target:{tagName:'SELECT',id:ids[0],value:v}});nodes.page.onchange({target:{tagName:'SELECT',id:ids[1],value:w}});checks(i,ids[0]+'='+v+','+ids[1]+'='+w)}}
let initial=out.find(o=>o.page===0).markup.replaceAll('\u00a0',' ');
for(const text of ['164.279','158.361','86,26%','15,96%','R$ 3.031.049,00','R$ 165.716,11','11.178','16.070'])assert(initial.includes(text),text);
assert(out.find(o=>o.state==='scenario=00_PLACEBO_HISTORICO').markup.includes('Nenhum registro neste recorte.'));
assert(out.find(o=>o.state==='priority=SEGURANCA').markup.match(/sem posição comercial/g).length===2);
assert(out.find(o=>o.page===6&&o.state==='inicial').markup.includes('0,2372'));
assert(out.find(o=>o.page===6&&o.state==='inicial').markup.includes('193 modelo vs. 191 recência'));
assert(out.find(o=>o.page===6&&o.state==='inicial').markup.includes('−1,84')||out.find(o=>o.page===6&&o.state==='inicial').markup.includes('-1,84'));
if(process.env.DUMP_ESTADOS)fs.writeFileSync(process.env.DUMP_ESTADOS,JSON.stringify(out));
const crypto=require('crypto');for(const t of ['', 'abc', 'recorrência — UTF-8', 'x'.repeat(10000)])assert.equal(vm.runInContext('sha256('+JSON.stringify(t)+')',ctx),crypto.createHash('sha256').update(t).digest('hex'));
let bad=JSON.parse(pkg);bad.linhas[0][2]=bad.linhas[0][2].replace('8649','8650');assert.throws(()=>vm.runInContext('validarPacote('+JSON.stringify(bad)+')',ctx));
let removed=JSON.parse(pkg);removed.linhas.pop();assert.throws(()=>vm.runInContext('validarPacote('+JSON.stringify(removed)+')',ctx));
console.log('SHA-256 conferido contra biblioteca nativa; alteração e remoção do conteúdo incorporado bloqueadas.');
console.log(n+' estados de renderização e eventos testados em Node; sem erros.');
