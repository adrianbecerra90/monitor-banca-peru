#!/usr/bin/env python3
"""Genera attack_catalogo.json (compacto) a partir de los JSON STIX oficiales de MITRE ATT&CK.

Se corre en la Mac (o en el build de Docker), NUNCA en el servidor: el JSON oficial pesa ~55 MB y ocupa varios cientos de
MB al cargarse. El servidor solo lee el compacto (< 2 MB).

Uso:
    python3 scripts/attack_catalogo.py                 # descarga enterprise y mobile de GitHub (rama master)
    python3 scripts/attack_catalogo.py --dir /ruta     # usa enterprise-attack.json y mobile-attack.json ya descargados
    python3 scripts/attack_catalogo.py --salida otro.json

Fuente: https://github.com/mitre-attack/attack-stix-data (carpetas enterprise-attack/ y mobile-attack/).
También incluye F3 (marco de fraude financiero de MITRE; IDs F…) para lo que ATT&CK no cubre.
Cada elemento del catálogo: {"id", "n" nombre, "t" tácticas, "k" tipo (tecnica|grupo|software|mitigacion),
"a" alias, "m" mitigaciones (IDs M…), "u" url, "d" dominio (enterprise|mobile)}.
"""
import argparse
import json
import os
import sys
import tempfile
import urllib.request
from datetime import datetime, timezone

BASE_URL = "https://raw.githubusercontent.com/mitre-attack/attack-stix-data/master/{d}/{d}.json"
# F3 (MITRE Fight Financial Fraud Framework, Center for Threat-Informed Defense): fraude financiero, mismo formato STIX
URL_F3 = "https://raw.githubusercontent.com/center-for-threat-informed-defense/fight-fraud-framework/main/public/f3-stix.json"
DOMINIOS = ("enterprise-attack", "mobile-attack", "f3")
RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUTAS_URL = {"tecnica": "techniques", "grupo": "groups", "software": "software", "mitigacion": "mitigations"}


def descargar(dominio, destino):
    ruta = os.path.join(destino, f"{dominio}.json")
    req = urllib.request.Request(URL_F3 if dominio == "f3" else BASE_URL.format(d=dominio), headers={"User-Agent": "attack-catalogo/1.0"})
    with urllib.request.urlopen(req, timeout=120) as r, open(ruta, "wb") as f:
        while True:
            b = r.read(1 << 20)
            if not b:
                break
            f.write(b)
    return ruta


def id_externo(o):
    for r in o.get("external_references", []):
        if r.get("source_name") in ("mitre-attack", "mitre-mobile-attack", "mitre-f3") and r.get("external_id"):
            return r["external_id"]
    return None


def url_de(tipo, id_):
    if id_.startswith("F") and id_[1:].isdigit():
        return f"https://ctid.mitre.org/fraud/#/techniques/{id_}"
    ruta = RUTAS_URL[tipo]
    return f"https://attack.mitre.org/{ruta}/{id_.replace('.', '/')}/" if tipo == "tecnica" else f"https://attack.mitre.org/{ruta}/{id_}/"


def procesar(ruta, dominio, catalogo):
    with open(ruta, encoding="utf-8") as f:
        objs = json.load(f)["objects"]
    version = next((o.get("x_mitre_version") for o in objs if o.get("type") == "x-mitre-collection"), None)
    vigente = lambda o: not o.get("revoked") and not o.get("x_mitre_deprecated")
    por_stix = {}
    for o in objs:
        t = o.get("type")
        if not vigente(o) or t not in ("attack-pattern", "intrusion-set", "malware", "tool", "course-of-action"):
            continue
        id_ = id_externo(o)
        if not id_:
            continue
        tipo = {"attack-pattern": "tecnica", "intrusion-set": "grupo", "malware": "software", "tool": "software",
                "course-of-action": "mitigacion"}[t]
        alias = [a for a in (o.get("aliases") or o.get("x_mitre_aliases") or []) if a and a != o["name"]]
        el = {"id": id_, "n": o["name"], "t": [k["phase_name"] for k in o.get("kill_chain_phases", [])],
              "k": tipo, "a": alias, "m": [], "d": {"mobile-attack": "mobile", "f3": "f3"}.get(dominio, "enterprise")}
        por_stix[o["id"]] = el
    for o in objs:  # mitigaciones: relación "mitigates" de course-of-action a attack-pattern
        if o.get("type") == "relationship" and o.get("relationship_type") == "mitigates" and vigente(o):
            m, t = por_stix.get(o["source_ref"]), por_stix.get(o["target_ref"])
            if m and t and m["k"] == "mitigacion" and t["k"] == "tecnica" and m["id"] not in t["m"]:
                t["m"].append(m["id"])
    for el in por_stix.values():
        el["u"] = url_de(el["k"], el["id"])
        if el["id"] in catalogo:  # un ID presente en enterprise y mobile: se fusionan tácticas y mitigaciones
            e = catalogo[el["id"]]
            for k in ("t", "m", "a"):
                e[k] += [x for x in el[k] if x not in e[k]]
            e["d"] = "enterprise+mobile"
        else:
            catalogo[el["id"]] = el
    return version


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", help="carpeta con enterprise-attack.json, mobile-attack.json y f3.json (si no, se descargan)")
    ap.add_argument("--salida", default=os.path.join(RAIZ, "attack_catalogo.json"))
    a = ap.parse_args()
    tmp = None
    if not a.dir:
        tmp = tempfile.mkdtemp(prefix="attack-")
    catalogo, versiones = {}, {}
    for d in DOMINIOS:
        ruta = os.path.join(a.dir, f"{d}.json") if a.dir else descargar(d, tmp)
        versiones[d] = procesar(ruta, d, catalogo)
        print(f"{d}: versión {versiones[d]}, acumulado {len(catalogo)} elementos")
    items = sorted(catalogo.values(), key=lambda e: e["id"])
    salida = {"version": versiones.get("enterprise-attack"), "versiones": versiones,
              "generado": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
              "fuente": "https://github.com/mitre-attack/attack-stix-data", "items": items}
    with open(a.salida, "w", encoding="utf-8") as f:
        json.dump(salida, f, ensure_ascii=False, separators=(",", ":"))
    n = {}
    for e in items:
        n[e["k"]] = n.get(e["k"], 0) + 1
    print(f"Escrito {a.salida} ({os.path.getsize(a.salida) / 1e6:.2f} MB):", n)
    if os.path.getsize(a.salida) > 2_000_000:
        sys.exit("AVISO: el catálogo supera 2 MB")


if __name__ == "__main__":
    main()
