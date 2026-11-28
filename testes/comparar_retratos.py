"""Comparação somente leitura de duas exportações agregadas 08A, pelo contrato da versão V1."""
import argparse
import csv
import hashlib
import json
import math
from collections import defaultdict
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
VERSAO = "PAINEL_PAGAMENTOS_V1"
TOL = 1e-12
COLUNAS = ["versao", "secao", "ordem", "registro_json", "sha256_registro", "sha256_pacote"]


def exigir(condicao, mensagem):
    if not condicao:
        raise ValueError(mensagem)


def sha(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def carregar_contrato():
    campos = defaultdict(list)
    with (RAIZ / "docs/contrato_exportacao.csv").open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            campos[r["secao"]].append(r)
    return campos


def carregar(arquivo, contrato):
    with open(arquivo, encoding="utf-8-sig", newline="") as f:
        rd = csv.DictReader(f)
        exigir(rd.fieldnames == COLUNAS, f"{arquivo}: colunas incompatíveis")
        linhas = list(rd)
    exigir(len(linhas) == 325, f"{arquivo}: quantidade incompatível")
    linhas.sort(key=lambda r: (r["secao"], int(r["ordem"])))
    exigir(all(r["versao"] == VERSAO for r in linhas), "Versão incompatível")
    exigir(all(sha(r["registro_json"]) == r["sha256_registro"] for r in linhas), "Hash de registro inválido")
    digest = sha(VERSAO + "\n" + "\n".join(f'{r["secao"]}|{int(r["ordem"])}|{r["sha256_registro"]}' for r in linhas))
    exigir({r["sha256_pacote"] for r in linhas} == {digest}, "Hash global inválido")
    contagem = defaultdict(int)
    dados = {}
    for r in linhas:
        secao = r["secao"]
        exigir(secao in contrato, f"Seção desconhecida: {secao}")
        contagem[secao] += 1
        exigir(r["ordem"] == str(contagem[secao]), f"Ordem inválida: {secao}")
        obj = json.loads(r["registro_json"])
        exigir(isinstance(obj, dict) and json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False) == r["registro_json"], "JSON não canônico")
        spec = contrato[secao]
        exigir(set(obj) == {c["campo"] for c in spec}, f"Campos incompatíveis: {secao}")
        chave = tuple(obj[c["campo"]] for c in spec if c["chave_logica"] == "sim")
        exigir(None not in chave and (secao, chave) not in dados, f"Chave inválida: {secao}, {chave}")
        dados[(secao, chave)] = obj
    exigir(set(contagem) == set(contrato), "Seções incompatíveis")
    for secao, spec in contrato.items():
        exigir(contagem[secao] == int(spec[0]["registros_secao"]), f"Contagem incompatível: {secao}")
    return digest, dados


def comparar(a, b, contrato):
    ha, da = carregar(a, contrato)
    hb, db = carregar(b, contrato)
    exigir(da.keys() == db.keys(), "Chaves lógicas divergentes")
    aceitos, max_delta, diffs = 0, 0.0, []
    for chave in da:
        for campo, x in da[chave].items():
            y = db[chave][campo]
            if type(x) is type(y) and x == y:
                continue
            if type(x) is float and type(y) is float and math.isclose(x, y, rel_tol=0.0, abs_tol=TOL):
                aceitos += 1
                max_delta = max(max_delta, abs(x-y))
            else:
                diffs.append((chave, campo, x, y))
    print(f"Origem: {ha}\nComparado: {hb}")
    print(f"{len(da)} chaves; {aceitos} diferenças numéricas toleradas (máx. {max_delta:.3g}); {len(diffs)} diferenças materiais.")
    for d in diffs[:20]:
        print("DIVERGÊNCIA:", d)
    exigir(not diffs, "Retratos incompatíveis para esta comparação")
    print("COMPARAÇÃO APROVADA — sem atestar nova execução ou liberar publicação.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("origem")
    p.add_argument("comparado")
    a = p.parse_args()
    try:
        comparar(a.origem, a.comparado, carregar_contrato())
    except (ValueError, KeyError, TypeError, OSError) as e:
        p.exit(1, f"COMPARAÇÃO REPROVADA: {e}\n")
