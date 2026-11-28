"""Validação local do candidato de documentação: não executa Spark nem publica."""
from pathlib import Path
import ast
import csv
import hashlib
import json
import collections
import shutil
import subprocess
import sys
import tempfile
import re

R = Path(__file__).resolve().parents[1]
P = R / "resultados/08A_pacote_interface_executiva.csv"
EXPECTED = "91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb"

# Verificar integridade byte a byte dos arquivos listados na versão candidata.
manifest = R / "SHA256SUMS.txt"
lines = manifest.read_text(encoding="utf-8").splitlines()
for line in lines:
    expected, rel = line.split("  ", 1)
    path = R / rel
    assert path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == expected, rel
assert {line.split("  ", 1)[1] for line in lines} == {
    str(p.relative_to(R)).replace("\\", "/") for p in R.rglob("*")
    if p.is_file() and p != manifest and "__pycache__" not in p.parts and p.suffix != ".pyc"
}, "Inventário incompleto ou arquivo não previsto."
print(f"Integridade de {len(lines)} arquivos: OK")

# Verificar fontes preservadas, sem execução PySpark, e inventário.
notebooks = sorted((R / "notebooks").iterdir())
assert len(notebooks) == 22
for p in notebooks:
    src = p.read_text(encoding="utf-8")
    if p.suffix == ".py":
        assert src.startswith("# Databricks notebook source")
        ast.parse(src)
    else:
        assert src.startswith("-- Databricks notebook source")
assert len([p for p in notebooks if p.suffix == ".py"]) == 21
gold=set()
for p in notebooks:
    if p.suffix != ".py" or not p.name.startswith(("05","06","07")):
        continue
    for n in ast.parse(p.read_text(encoding="utf-8")).body:
        if isinstance(n,ast.Assign) and isinstance(n.value,ast.Dict) and any(isinstance(t,ast.Name) and t.id in ("views","schemas") for t in n.targets):
            gold.update(k.value for k in n.value.keys)
gold.update(("base_modelo_recorrencia","perfil_temporal_modelo_recorrencia","perfil_amostras_modelo_recorrencia","pacote_interface_pagamentos"))
assert len(gold)==45
dicionario=(R/"docs/dicionario_dados.md").read_text(encoding="utf-8")
assert all(f"`{n}`" in dicionario for n in gold)
print("22 fontes Databricks; 21 Python parseáveis; 45 tabelas Gold no dicionário: OK")
orig=R/"docs/historico/05B_friccoes_pagamentos_original.py"
assert hashlib.sha256(orig.read_bytes()).hexdigest()=="71728424f0c5c23325a0cdd464aff516851d69251c536e377b59b504baaf5076"
def consulta(p):
    return next(n.value for n in ast.walk(ast.parse(p.read_text(encoding="utf-8"))) if isinstance(n,ast.Constant) and isinstance(n.value,str) and "CAST(SUM(((m.recusados_inicio" in n.value)
assert consulta(R/"notebooks/05B_friccoes_pagamentos.py").replace("pg_fric_mes","pg11b_mensal")==consulta(R/"notebooks/11B_estabilidade_friccoes.py")
print("05B histórico preservado; consulta de escala fixa idêntica ao ensaio 11B: OK")


with P.open(encoding="utf-8-sig", newline="") as f:
    rows=list(csv.DictReader(f))
assert len(rows)==325 and len(set(x["secao"] for x in rows))==30
sha=lambda x:hashlib.sha256(x.encode("utf-8")).hexdigest()
assert all(sha(x["registro_json"])==x["sha256_registro"] for x in rows)
assert sha("PAINEL_PAGAMENTOS_V1\n"+"\n".join(f'{x["secao"]}|{int(x["ordem"])}|{x["sha256_registro"]}' for x in rows))==EXPECTED
assert {x["sha256_pacote"] for x in rows}=={EXPECTED}
sections=collections.defaultdict(list)
for row in rows: sections[row["secao"]].append(json.loads(row["registro_json"]))
with (R/"docs/contrato_exportacao.csv").open(encoding="utf-8-sig",newline="") as f:
    fields=list(csv.DictReader(f))
assert len(fields)==351
for sec,items in sections.items():
    spec=[x for x in fields if x["secao"]==sec]
    keys=[x["campo"] for x in spec if x["chave_logica"]=="sim"]
    assert set(x["campo"] for x in spec)==set(items[0]) and all(set(x)==set(items[0]) for x in items)
    assert len({tuple(x[k] for k in keys) for x in items})==len(items)
    for x in spec:
        assert int(x["registros_secao"])==len(items) and int(x["nulos_no_retrato"])==sum(i[x["campo"]] is None for i in items)
    assert not (set(items[0]) & {"cliente_id","cartao_id","tentativa_id","episodio_id","estabelecimento_id","episodio_verdade_id"})
print("30 seções, 325 linhas e 351 pares seção-campo: OK")
# Relative Markdown links.
for p in R.rglob("*.md"):
    for link in re.findall(r"\]\(([^)]+)\)",p.read_text(encoding="utf-8")):
        if not link.startswith(("http:","https:","#","mailto:")):
            rel=link.split("#",1)[0]
            assert (p.parent/rel).exists(), f"{p.name}: {link}"
print("Links relativos de Markdown: OK")
# Recriar HTML em temporário; comparar com arquivo publicado no pacote, sem mutações.
with tempfile.TemporaryDirectory() as tmp:
    d=Path(tmp)
    html=d/"painel_pagamentos_v1.html"
    subprocess.run([sys.executable,str(R/"interface/08B_gerar_interface.py"),str(P),"--saida",str(html)],check=True)
    assert html.read_bytes()==(R/"interface/painel_pagamentos_v1.html").read_bytes()
    if shutil.which("node"):
        subprocess.run(["node",str(R/"interface/08B_teste_interface.js")],cwd=d,check=True)
    else: print("Node não encontrado: teste DOM não executado nesta máquina.")
    financial=d/"evidencias_financeiras.json"
    subprocess.run([sys.executable,str(R/"financeiro/09A_extrair_evidencias.py"),str(P),str(financial)],check=True)
    assert json.loads(financial.read_text(encoding="utf-8"))==json.loads((R/"financeiro/evidencias_financeiras.json").read_text(encoding="utf-8"))
assert (R/"docs/index.html").read_bytes()==(R/"interface/painel_pagamentos_v1.html").read_bytes()
assert (R/"docs/.nojekyll").is_file()
print("Cópia para hospedagem estática idêntica ao painel aprovado: OK")
print("Painel e evidências financeiras reproduzíveis a partir do retrato original: OK")
subprocess.run([sys.executable,str(R/"testes/comparar_retratos.py"),str(P),str(P)],check=True)
if shutil.which("node"):
    subprocess.run([sys.executable,str(R/"testes/verificar_interface_estatica.py")],check=True)
print("VERIFICAÇÃO LOCAL DO PACOTE APROVADA — não é auditoria Databricks nem liberação operacional.")
