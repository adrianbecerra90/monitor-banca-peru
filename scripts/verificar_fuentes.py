#!/usr/bin/env python3
"""Verifica las fuentes de inteligencia (§4 y §13 de docs/DISENO-INTELIGENCIA-CIBER.md) desde la red donde se corre.

Para cada fuente de una lista JSON [{"id", "url", ...}] hace un GET (uno a la vez, 25 s de tiempo límite, hasta 3 MB) y
reporta: código HTTP, formato detectado (rss|atom|rdf|json|html|otro), número de ítems, fecha del más reciente y, si es
una página HTML, los feeds que declara (<link rel="alternate">). Solo biblioteca estándar.

Uso (conviene correrlo en el servidor, que es desde donde leerá el monitor):
    python3 scripts/verificar_fuentes.py fuentes.json [--solo id1,id2] [--salida resultado.json]
"""
import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36"
MAX = 3 * 1024 * 1024


def fecha(v):
    if not v:
        return None
    v = v.strip()
    for f in (lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")), parsedate_to_datetime):
        try:
            d = f(v)
            return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
        except Exception:
            pass
    return None


def analizar(cuerpo, ctype):
    txt = cuerpo[:400].decode("utf-8", "ignore").lstrip().lower()
    r = {"formato": "otro", "items": 0, "reciente": None, "feeds": []}
    if txt.startswith(("{", "[")):
        try:
            d = json.loads(cuerpo)
        except Exception:
            return r
        r["formato"] = "json"
        lista = d if isinstance(d, list) else next((v for v in d.values() if isinstance(v, list)), []) if isinstance(d, dict) else []
        r["items"] = len(lista)
        fechas = []
        for e in lista[:2000]:
            if isinstance(e, dict):
                for k in ("dateAdded", "date", "published", "discovered", "updated", "dateReported", "AddedDate", "datePublished",
                          "firstSeen", "first_seen", "modified", "created", "updatedAt"):
                    if k in e and fecha(str(e[k])):
                        fechas.append(fecha(str(e[k])))
                        break
        r["reciente"] = max(fechas).isoformat() if fechas else None
        return r
    if "<html" in txt or "<!doctype html" in txt or "text/html" in (ctype or ""):
        r["formato"] = "html"
        pag = cuerpo.decode("utf-8", "ignore")
        r["feeds"] = list(dict.fromkeys(re.findall(
            r'<link[^>]+type=["\']application/(?:rss|atom)\+xml["\'][^>]*href=["\']([^"\']+)', pag, re.I)
            + re.findall(r'<link[^>]+href=["\']([^"\']+)["\'][^>]+type=["\']application/(?:rss|atom)\+xml', pag, re.I)))[:5]
        r["items"] = len(re.findall(r"<a\s[^>]*href=", pag, re.I))
        return r
    if txt.startswith("<?xml") or txt.startswith("<rss") or txt.startswith("<feed") or txt.startswith("<rdf") or "<rss" in txt or "<feed" in txt:
        if b"<!DOCTYPE" in cuerpo[:2000] or b"<!ENTITY" in cuerpo[:5000]:
            r["formato"] = "xml-con-doctype (rechazado)"
            return r
        try:
            raiz = ET.fromstring(cuerpo)
        except ET.ParseError as e:
            r["formato"] = f"xml-invalido ({str(e)[:40]})"
            return r
        tag = raiz.tag.split("}")[-1].lower()
        r["formato"] = {"rss": "rss", "feed": "atom", "rdf": "rdf"}.get(tag, "xml:" + tag)
        items = [e for e in raiz.iter() if e.tag.split("}")[-1] in ("item", "entry")]
        r["items"] = len(items)
        fechas = []
        for e in items:
            for h in e:
                if h.tag.split("}")[-1] in ("pubDate", "updated", "published", "date") and fecha(h.text):
                    fechas.append(fecha(h.text))
                    break
        r["reciente"] = max(fechas).isoformat() if fechas else None
    return r


def verificar(f):
    t0 = time.time()
    req = urllib.request.Request(f["url"], headers={"User-Agent": UA, "Accept": "*/*", "Accept-Language": "es,en;q=0.8"})
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            cuerpo = resp.read(MAX + 1)
            codigo, ctype, final = resp.status, resp.headers.get("Content-Type", ""), resp.geturl()
    except urllib.error.HTTPError as e:
        return {"id": f["id"], "url": f["url"], "http": e.code, "error": f"HTTP {e.code}", "seg": round(time.time() - t0, 1)}
    except Exception as e:
        return {"id": f["id"], "url": f["url"], "http": None, "error": f"{type(e).__name__}: {str(e)[:60]}", "seg": round(time.time() - t0, 1)}
    r = {"id": f["id"], "url": f["url"], "http": codigo, "bytes": len(cuerpo), "seg": round(time.time() - t0, 1)}
    if final != f["url"]:
        r["final"] = final
    if len(cuerpo) > MAX:
        r["error"] = "mayor de 3 MB"
        return r
    r.update(analizar(cuerpo, ctype))
    return r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("lista")
    ap.add_argument("--solo", default="")
    ap.add_argument("--salida", default="")
    a = ap.parse_args()
    fuentes = json.load(open(a.lista, encoding="utf-8"))
    solo = {x for x in a.solo.split(",") if x}
    out = []
    for f in fuentes:
        if solo and f["id"] not in solo:
            continue
        r = verificar(f)
        out.append(r)
        print(json.dumps(r, ensure_ascii=False), flush=True)
        time.sleep(12 if "news.google.com" in f["url"] else 0.3)  # Google News responde 429 si se pide en ráfaga
    if a.salida:
        json.dump(out, open(a.salida, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    ok = sum(1 for r in out if r.get("http") == 200 and r.get("formato") not in ("otro",) and not r.get("error"))
    print(f"# {ok}/{len(out)} responden con contenido reconocible", file=sys.stderr)


if __name__ == "__main__":
    main()
