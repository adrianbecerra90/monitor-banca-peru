"""Inventario de quebradas críticas (módulo FEN). Se ejecuta fuera del servidor:

    python3 scripts/fen_quebradas.py overpass.json static/geo/zonas.json static/geo/quebradas.json

Entrada: quebradas con nombre y trazo de OpenStreetMap (consulta Overpass por zonas críticas: Lima este, sur y norte,
Trujillo, Chiclayo, Piura-Sullana, Talara, Tumbes, Chimbote, Ica, Arequipa, Tacna y Moquegua-Ilo). Se conservan las de
1,5 km o más con nombre propio y se agregan quebradas conocidas que OSM no tiene, con ubicación aproximada (marcada).
Para cada una: desembocadura (extremo más bajo del trazo), cabecera (extremo más alto; ahí se mide la lluvia que la
activa), distrito y provincia, y los nombres con que se la busca en los textos.
"""
import json
import math
import sys
import time
import urllib.request

# Conocidas sin trazo en OSM: (nombre, lat, lon de la zona urbana, zona). La cabecera se busca como el punto más alto a
# ~5-8 km. Ubicación aproximada.
MANUALES = [
    ("Quebrada Quirio", -11.928, -76.690, "Lima este (Chosica)"),
    ("Quebrada Carossio", -11.935, -76.702, "Lima este (Chosica)"),
    ("Quebrada Mariscal Castilla", -11.946, -76.712, "Lima este (Chosica)"),
    ("Quebrada Santo Domingo", -11.921, -76.678, "Lima este (Chosica)"),
    ("Quebrada La Ronda", -11.938, -76.695, "Lima este (Chosica)"),
    ("Quebrada Los Cóndores", -11.977, -76.765, "Lima este (Chaclacayo)"),
    ("Quebrada Cansas", -14.035, -75.700, "Ica"),
    ("Quebrada Tortolitas", -14.010, -75.690, "Ica"),
]


def elev(puntos):
    out = []
    for i in range(0, len(puntos), 90):
        lote = puntos[i:i + 90]
        url = ("https://api.open-meteo.com/v1/elevation?latitude=" + ",".join(f"{p[0]:.4f}" for p in lote)
               + "&longitude=" + ",".join(f"{p[1]:.4f}" for p in lote))
        for intento in range(8):
            try:
                with urllib.request.urlopen(url, timeout=60) as r:
                    out += json.load(r)["elevation"]
                break
            except Exception:
                time.sleep(30 * (intento + 1))
        else:
            raise RuntimeError("sin respuesta de la API de altitud")
        time.sleep(2)
    return out


_DIST = []


def _pip(x, y, r):
    dentro, j = False, len(r) - 1
    for i in range(len(r)):
        if (r[i][1] > y) != (r[j][1] > y) and x < (r[j][0] - r[i][0]) * (y - r[i][1]) / ((r[j][1] - r[i][1]) or 1e-12) + r[i][0]:
            dentro = not dentro
        j = i
    return dentro


def distrito_cercano(lat, lon, zonas):
    """Distrito que contiene el punto (polígonos de static/geo/distritos.json); si cae fuera (mar, borde), el más
    cercano por centroide."""
    if not _DIST:
        g = json.load(open("static/geo/distritos.json", encoding="utf-8"))
        _DIST.extend((f["properties"]["u"], f["geometry"]) for f in g["features"])
    por_ub = {z["ubigeo"]: z for z in zonas}
    for ub, geo in _DIST:
        polis = geo["coordinates"] if geo["type"] == "MultiPolygon" else [geo["coordinates"]]
        if any(_pip(lon, lat, p[0]) for p in polis) and ub in por_ub:
            return por_ub[ub]
    return min((z for z in zonas if z["nivel"] == "dist"), key=lambda z: (z["lat"] - lat) ** 2 + (z["lon"] - lon) ** 2)


def alias(nombre):
    n = nombre.lower()
    for p in ("quebrada de los ", "quebrada de la ", "quebrada del ", "quebrada de ", "quebrada "):
        if n.startswith(p):
            n = n[len(p):]
            break
    return n


def main(overpass_json, zonas_json, salida):
    zonas = json.load(open(zonas_json, encoding="utf-8"))
    osm = [q for q in json.load(open(overpass_json, encoding="utf-8"))
           if q["largo"] * 111 >= 1.5 and q["nombre"].strip().lower() not in ("quebrada", "quebrada seca")]
    # extremos de cada quebrada: los dos extremos del tramo más largo; luego se decide cuál es la cabecera por altitud
    cands = []
    for q in osm:
        t = max(q["tramos"], key=len)
        cands.append((q, (t[0]["lat"], t[0]["lon"]), (t[-1]["lat"], t[-1]["lon"])))
    alt = elev([p for _, a, b in cands for p in (a, b)])
    out = []
    for k, (q, a, b) in enumerate(cands):
        ea, eb = alt[2 * k], alt[2 * k + 1]
        cab, des = (a, b) if ea >= eb else (b, a)
        d = distrito_cercano(des[0], des[1], zonas)
        out.append({"nombre": q["nombre"], "zona": q["zona"], "ubicacion": "OpenStreetMap (trazo)",
                    "desembocadura": [round(des[0], 4), round(des[1], 4)], "cabecera": [round(cab[0], 4), round(cab[1], 4)],
                    "elev_cabecera": round(max(ea, eb)), "elev_desembocadura": round(min(ea, eb)),
                    "largo_km": round(q["largo"] * 111, 1), "distrito": d["ubigeo"], "provincia": d["ubigeo"][:4],
                    "distrito_nombre": d["nombre"], "region": d.get("region"), "alias": [alias(q["nombre"])]})
    # manuales: cabecera = punto más alto en un anillo de 3 a 8 km
    for nombre, lat, lon, zona in MANUALES:
        anillo = [(lat + r * math.sin(a) / 111, lon + r * math.cos(a) / 111) for r in (3, 5, 8)
                  for a in [i * math.pi / 6 for i in range(12)]]
        e = elev(anillo)
        j = max(range(len(e)), key=lambda i: e[i])
        e0 = elev([(lat, lon)])[0]
        d = distrito_cercano(lat, lon, zonas)
        out.append({"nombre": nombre, "zona": zona, "ubicacion": "aproximada (zona urbana; sin trazo en OpenStreetMap)",
                    "desembocadura": [lat, lon], "cabecera": [round(anillo[j][0], 4), round(anillo[j][1], 4)],
                    "elev_cabecera": round(e[j]), "elev_desembocadura": round(e0), "largo_km": None,
                    "distrito": d["ubigeo"], "provincia": d["ubigeo"][:4], "distrito_nombre": d["nombre"],
                    "region": d.get("region"), "alias": [alias(nombre)]})
    with open(salida, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    for q in out:
        print(f"{q['zona'][:26]:<27}{q['nombre'][:34]:<35}{q['distrito_nombre'][:22]:<23}cabecera {q['elev_cabecera']:>5} m"
              f"  desemb. {q['elev_desembocadura']:>5} m  {q['ubicacion'][:12]}")
    print(len(out), "quebradas")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
