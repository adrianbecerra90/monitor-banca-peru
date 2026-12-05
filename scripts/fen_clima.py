"""Climatología de lluvia por provincia (fase F2 del módulo FEN). Se ejecuta fuera del servidor, una sola vez:

    python3 scripts/fen_clima.py static/geo/zonas.json static/geo/clima_normales.json

Para el punto central de cada provincia descarga la lluvia diaria 1991-2020 (NASA POWER, reanálisis MERRA-2)
y calcula, por mes:
  normal_mm   lluvia mensual media
  p75…p99     percentiles de la lluvia diaria en días con lluvia (>= 1 mm)
  normal_3d   suma de 3 días media (todos los días del mes)
  normal_7d   suma de 7 días media
Salida: {ubigeo: {mes(1-12): {...}}}. Reanudable: guarda lo avanzado y retoma si se corta.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request


def percentil(xs, q):
    if not xs:
        return 0.0
    xs = sorted(xs)
    k = (len(xs) - 1) * q
    i = int(k)
    return xs[i] + (xs[min(i + 1, len(xs) - 1)] - xs[i]) * (k - i)


def bajar(lat, lon):
    """Lluvia diaria 1991-2020 de NASA POWER (reanálisis MERRA-2 corregido, PRECTOTCORR, mm/día). Una sola consulta
    por punto y sin clave (el plan gratuito de Open-Meteo cuenta 30 años como ~780 consultas por punto)."""
    url = ("https://power.larc.nasa.gov/api/temporal/daily/point?parameters=PRECTOTCORR&community=AG"
           "&longitude=%.4f&latitude=%.4f&start=19910101&end=20201231&format=JSON" % (lon, lat))
    for intento in range(6):
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                v = json.load(r)["properties"]["parameter"]["PRECTOTCORR"]
            return [(f"{k[:4]}-{k[4:6]}-{k[6:]}", x if x is not None and x >= 0 else 0.0) for k, x in sorted(v.items())]
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(60 * (intento + 1))
                continue
            raise
        except Exception:
            time.sleep(10 * (intento + 1))
    raise RuntimeError("no se pudo descargar")


def normales(serie):
    por_mes = {m: {"dias": [], "meses": {}, "s3": [], "s7": []} for m in range(1, 13)}
    vals = [v or 0.0 for _, v in serie]
    for i, (f, v) in enumerate(serie):
        m = int(f[5:7])
        v = v or 0.0
        pm = por_mes[m]
        if v >= 1:
            pm["dias"].append(v)
        pm["meses"][f[:7]] = pm["meses"].get(f[:7], 0.0) + v
        if i >= 2:
            pm["s3"].append(sum(vals[i - 2:i + 1]))
        if i >= 6:
            pm["s7"].append(sum(vals[i - 6:i + 1]))
    out = {}
    for m, pm in por_mes.items():
        out[str(m)] = {"normal_mm": round(sum(pm["meses"].values()) / max(1, len(pm["meses"])), 1),
                       "p75": round(percentil(pm["dias"], .75), 1), "p90": round(percentil(pm["dias"], .90), 1),
                       "p95": round(percentil(pm["dias"], .95), 1), "p99": round(percentil(pm["dias"], .99), 1),
                       "normal_3d": round(sum(pm["s3"]) / max(1, len(pm["s3"])), 1),
                       "normal_7d": round(sum(pm["s7"]) / max(1, len(pm["s7"])), 1),
                       "dias_lluvia": round(len(pm["dias"]) / 30, 1)}
    return out


def main(zonas_json, salida):
    zonas = [z for z in json.load(open(zonas_json, encoding="utf-8")) if z["nivel"] == "prov"]
    hecho = json.load(open(salida, encoding="utf-8")) if os.path.exists(salida) else {}
    for i, z in enumerate(zonas, 1):
        if z["ubigeo"] in hecho:
            continue
        hecho[z["ubigeo"]] = normales(bajar(z["lat"], z["lon"]))
        print(f"{i}/{len(zonas)} {z['nombre']}: enero {hecho[z['ubigeo']]['1']['normal_mm']} mm", flush=True)
        with open(salida + ".tmp", "w", encoding="utf-8") as f:
            json.dump(hecho, f, separators=(",", ":"))
        os.replace(salida + ".tmp", salida)
        time.sleep(1)
    print("listo:", len(hecho), "provincias")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
