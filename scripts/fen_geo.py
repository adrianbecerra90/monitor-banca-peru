"""Base geográfica del módulo FEN (fase F0). Se ejecuta fuera del servidor, una sola vez (o al actualizar límites):

    python3 scripts/fen_geo.py <carpeta_con_geojson_de_juaneladio> static/geo

Entrada: peru_departamental_simple.geojson, peru_provincial_simple.geojson y peru_distrital_simple.geojson
(github.com/juaneladio/peru-geojson). Salida en static/geo:
  departamentos.json, provincias.json, distritos.json  GeoJSON simplificados (coordenadas a 3 decimales, ~100 m)
  zonas.json  [{ubigeo, nivel, nombre, departamento, provincia, lat, lon, region}]  (dep, prov y dist)
La región natural (costa/sierra/selva) de cada provincia sale de la altitud de su punto central (API de elevación
de Open-Meteo, gratuita) y de si el departamento tiene litoral. Es una aproximación editable en zonas.json.
"""
import json
import math
import os
import sys
import time
import urllib.request

# erratas del GeoJSON de origen (la misma provincia viene partida en dos piezas con nombres distintos)
CORRECCIONES = {"PUIRA": "PIURA", "VICTOR FAFARDO": "VICTOR FAJARDO"}
COSTEROS = {"TUMBES", "PIURA", "LAMBAYEQUE", "LA LIBERTAD", "ANCASH", "LIMA", "CALLAO", "ICA", "AREQUIPA",
            "MOQUEGUA", "TACNA"}


def dp(puntos, tol):
    """Douglas-Peucker iterativo."""
    if len(puntos) < 5:
        return puntos
    marca = [False] * len(puntos)
    marca[0] = marca[-1] = True
    pila = [(0, len(puntos) - 1)]
    while pila:
        a, b = pila.pop()
        (x1, y1), (x2, y2) = puntos[a], puntos[b]
        dx, dy = x2 - x1, y2 - y1
        n = math.hypot(dx, dy) or 1e-12
        idx, dmax = None, -1.0
        for i in range(a + 1, b):
            x, y = puntos[i]
            d = abs(dy * x - dx * y + x2 * y1 - y2 * x1) / n
            if d > dmax:
                idx, dmax = i, d
        if idx is not None and dmax > tol:
            marca[idx] = True
            pila += [(a, idx), (idx, b)]
    return [p for p, m in zip(puntos, marca) if m]


def anillo(r, tol):
    # un anillo cerrado empieza y termina en el mismo punto: se parte en el vértice más lejano y se simplifican las
    # dos mitades (si no, Douglas-Peucker ve un segmento de largo cero y lo reduce a nada)
    x0, y0 = r[0]
    k = max(range(len(r)), key=lambda i: (r[i][0] - x0) ** 2 + (r[i][1] - y0) ** 2)
    s = dp(r[:k + 1], tol)[:-1] + dp(r[k:], tol)
    s = [[round(x, 3), round(y, 3)] for x, y in s]
    out = [p for i, p in enumerate(s) if i == 0 or p != s[i - 1]]
    if out[0] != out[-1]:
        out.append(out[0])
    return out if len(out) >= 4 else None


def simplificar(geom, tol):
    polis = geom["coordinates"] if geom["type"] == "MultiPolygon" else [geom["coordinates"]]
    res = []
    for poli in polis:
        rings = [anillo(r, tol) for r in poli]
        if rings and rings[0]:
            res.append([r for r in rings if r])
    if not res:
        return None
    return {"type": "MultiPolygon", "coordinates": res} if len(res) > 1 else {"type": "Polygon", "coordinates": res[0]}


def centroide(geom):
    """Centroide del polígono de mayor área (evita islas)."""
    polis = geom["coordinates"] if geom["type"] == "MultiPolygon" else [geom["coordinates"]]
    mejor, area_max = None, -1
    for poli in polis:
        r = poli[0]
        a = cx = cy = 0.0
        for (x1, y1), (x2, y2) in zip(r, r[1:]):
            c = x1 * y2 - x2 * y1
            a += c
            cx += (x1 + x2) * c
            cy += (y1 + y2) * c
        if a and abs(a) > area_max:
            area_max, mejor = abs(a), (cy / (3 * a), cx / (3 * a))
    return mejor


def elevaciones(puntos):
    out = []
    for i in range(0, len(puntos), 90):
        lote = puntos[i:i + 90]
        url = ("https://api.open-meteo.com/v1/elevation?latitude=" + ",".join(f"{p[0]:.3f}" for p in lote)
               + "&longitude=" + ",".join(f"{p[1]:.3f}" for p in lote))
        with urllib.request.urlopen(url, timeout=30) as r:
            out += json.load(r)["elevation"]
        time.sleep(1)
    return out


def region(dep, elev):
    if dep in COSTEROS:
        return "costa" if elev < 800 else ("sierra" if elev >= 1500 or dep not in ("PIURA", "LAMBAYEQUE") else "costa")
    return "sierra" if elev >= 2000 else "selva"


def main(origen, destino):
    os.makedirs(destino, exist_ok=True)
    cfg = {"departamental": ("departamentos", 0.01), "provincial": ("provincias", 0.006),
           "distrital": ("distritos", 0.003)}
    zonas = []
    for nombre, (salida, tol) in cfg.items():
        d = json.load(open(os.path.join(origen, f"peru_{nombre}_simple.geojson"), encoding="utf-8"))
        # une las piezas de un mismo ubigeo en un solo multipolígono
        grupos = {}
        for f in d["features"]:
            if not f.get("geometry"):
                continue
            p = f["properties"]
            ub = p.get("FIRST_IDDP") or p.get("FIRST_IDPR") or p.get("IDDIST")
            g0 = f["geometry"]
            polis = g0["coordinates"] if g0["type"] == "MultiPolygon" else [g0["coordinates"]]
            if ub in grupos:
                grupos[ub]["geometry"]["coordinates"] += polis
            else:
                grupos[ub] = {"properties": p, "geometry": {"type": "MultiPolygon", "coordinates": list(polis)}}
        feats = []
        for f in grupos.values():
            p = f["properties"]
            if not f.get("geometry"):
                continue
            if nombre == "departamental":
                ub, nom, dep, prov = p["FIRST_IDDP"], p["NOMBDEP"], p["NOMBDEP"], None
            elif nombre == "provincial":
                ub, nom, dep, prov = p["FIRST_IDPR"], p["NOMBPROV"], p["FIRST_NOMB"], p["NOMBPROV"]
            else:
                ub, nom, dep, prov = p["IDDIST"], p["NOMBDIST"], p["NOMBDEP"], p["NOMBPROV"]
            nom, dep = CORRECCIONES.get(nom, nom), CORRECCIONES.get(dep, dep)
            prov = CORRECCIONES.get(prov, prov) if prov else prov
            g = simplificar(f["geometry"], tol)
            if not g:
                continue
            c = centroide(f["geometry"])
            feats.append({"type": "Feature", "properties": {"u": ub, "n": nom.title()}, "geometry": g})
            zonas.append({"ubigeo": ub, "nivel": salida[:4], "nombre": nom.title(), "departamento": dep.title(),
                          "provincia": prov.title() if prov else None, "lat": round(c[0], 4), "lon": round(c[1], 4)})
        with open(os.path.join(destino, f"{salida}.json"), "w", encoding="utf-8") as fh:
            json.dump({"type": "FeatureCollection", "features": feats}, fh, ensure_ascii=False, separators=(",", ":"))
        print(salida, len(feats), "zonas,", os.path.getsize(os.path.join(destino, f"{salida}.json")) // 1024, "KB")
    provs = [z for z in zonas if z["nivel"] == "prov"]
    elev = elevaciones([(z["lat"], z["lon"]) for z in provs])
    reg_prov = {}
    for z, e in zip(provs, elev):
        z["elev"] = round(e or 0)
        z["region"] = region(z["departamento"].upper(), e or 0)
        reg_prov[z["ubigeo"]] = z["region"]
    for z in zonas:
        if z["nivel"] == "dist":
            z["region"] = reg_prov.get(z["ubigeo"][:4], "sierra")
    with open(os.path.join(destino, "zonas.json"), "w", encoding="utf-8") as fh:
        json.dump(zonas, fh, ensure_ascii=False, separators=(",", ":"))
    print("zonas.json:", len(zonas), "registros; regiones:",
          {r: sum(1 for z in provs if z["region"] == r) for r in ("costa", "sierra", "selva")})


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
