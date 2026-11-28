"""Inspeção sem navegador de estados HTML gerados. Não certifica acessibilidade ou layout."""
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
import json
import os
import re
import subprocess
import tempfile

R = Path(__file__).resolve().parents[1]
I = R / "interface"


class Estrutura(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tags = []
    def handle_starttag(self, tag, attrs):
        self.tags.append((tag, dict(attrs)))


def luminancia(c):
    rgb = [int(c[i:i+2], 16)/255 for i in (1, 3, 5)]
    return sum(k*(v/12.92 if v <= .04045 else ((v+.055)/1.055)**2.4) for k,v in zip((.2126,.7152,.0722),rgb))


def contraste(a,b):
    x,y=sorted((luminancia(a),luminancia(b)))
    return (y+.05)/(x+.05)


with tempfile.TemporaryDirectory() as temp:
    arquivo = Path(temp) / "estados.json"
    subprocess.run(["node", "08B_teste_interface.js"], cwd=I, env={**os.environ, "DUMP_ESTADOS": str(arquivo)}, check=True)
    estados = json.loads(arquivo.read_text())
assert len(estados) == 62 and {e["page"] for e in estados} == set(range(8))
seletores = tabelas = imagens = 0
for e in estados:
    html = Estrutura()
    html.feed(e["markup"])
    tags = html.tags
    assert sum(t=="h1" for t,a in tags) == 1
    ids = [a["id"] for t,a in tags if "id" in a]
    assert len(ids) == len(set(ids))
    labels = {a.get("for") for t,a in tags if t=="label"}
    for t,a in tags:
        if t == "select":
            assert a.get("id") in labels
            seletores += 1
        if t == "svg":
            assert a.get("aria-hidden") == "true" or (a.get("role")=="img" and a.get("aria-label"))
            imagens += 1
        if t == "th":
            assert a.get("scope") in ("col","row")
        if t in ("script","link","iframe","img"):
            assert not re.match(r"^(https?:)?//", a.get("src",a.get("href","")))
    tables = [a for t,a in tags if t=="table"]
    scroll = [a for t,a in tags if t=="div" and "scroll" in a.get("class","").split()]
    assert len(tables)==len(scroll)
    assert all(a.get("aria-label") for a in tables)
    assert all(a.get("tabindex")=="0" and a.get("role")=="region" and a.get("aria-label") for a in scroll)
    tabelas += len(tables)
css = (I/"interface_template.html").read_text()
for selector, bg in [(".head-index","#f4f6f9"),(".footer","#f4f6f9"),(".eyebrow","#f4f6f9"),(".card .section-tag","#ffffff"),(".controls label","#f7f9fc"),(".precision-interval text","#f6f8fb"),(".op .label","#fbfcfd"),(".top-left","#ffffff"),(".exec-kpi .subline","#ffffff")]:
    regra = re.search(re.escape(selector)+r"\{([^}]+)\}",css)
    assert regra, selector
    cor = re.search(r"(?:color|fill):\s*(#[0-9a-f]{6})",regra[1])[1]
    assert contraste(cor,bg)>=4.5, (selector,cor,bg)
assert contraste("#2456b7","#ffffff")>=3
assert contraste("#a2c6ff","#14253b")>=3
print(f"ESTRUTURA INTERFACE: 62 estados, 8 páginas, {seletores} seletores, {tabelas} tabelas, {imagens} SVG; contraste nos 9 pares selecionados: OK.")
print("Inspeção estrutural; não substitui revisão visual, leitores de tela ou navegação real.")
