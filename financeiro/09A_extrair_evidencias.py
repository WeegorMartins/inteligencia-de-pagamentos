"""Extrai somente evidências agregadas, verificando o contrato lógico 08A."""
import argparse, csv, hashlib, json, collections
from pathlib import Path
p=argparse.ArgumentParser()
p.add_argument("csv", type=Path)
p.add_argument("saida",type=Path)
a=p.parse_args()
sha=lambda s:hashlib.sha256(s.encode("utf-8")).hexdigest()
with a.csv.open(encoding="utf-8-sig",newline="") as f: rows=list(csv.DictReader(f))
assert len(rows)==325 and len({r["secao"] for r in rows})==30
assert {r["versao"] for r in rows}=={"PAINEL_PAGAMENTOS_V1"}
assert all(sha(r["registro_json"])==r["sha256_registro"] for r in rows)
digest=sha("PAINEL_PAGAMENTOS_V1\n"+"\n".join(f"{r['secao']}|{int(r['ordem'])}|{r['sha256_registro']}" for r in rows))
assert {r["sha256_pacote"] for r in rows}=={digest}
assert digest=="91cc04020869a61f1a74982b9c28d18cfbb9ec5bb50d0169d5830bf73b0f31eb"
sec=collections.defaultdict(list)
for r in rows:sec[r["secao"]].append(json.loads(r["registro_json"]))
expected={"crm_simulacao":6,"crm_sensibilidade":10,"crm_historico":1,"crm_elegibilidade":9,"crm_protecoes":6,"resumo":1,"metadados":1}
assert all(len(sec[k])==n for k,n in expected.items())
out={k:sec[k] for k in expected};out["digest"]=digest
a.saida.write_text(json.dumps(out,ensure_ascii=False,indent=2),encoding="utf-8")
print("Evidências verificadas", digest)
