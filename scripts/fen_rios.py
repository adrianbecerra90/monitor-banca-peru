"""Ríos vigilados por caudal (fase F3 del módulo FEN, GloFAS vía Open-Meteo Flood). Fuera del servidor, una vez:

    python3 scripts/fen_rios.py static/geo/zonas.json static/geo/rios.json

GloFAS trabaja en celdas de 0,05°: el punto de una ciudad puede caer fuera del cauce. Para cada río se prueban las
celdas vecinas (±0,15°) y se elige la de mayor caudal medio del último mes (en Lima la búsqueda amplia salta
al Rímac: Chillón y Lurín se fijaron a mano en su propia celda); luego se calculan los percentiles del
caudal diario 2019-2023 (P50, P90, P95, P99). El monitor compara el pronóstico de 7 días con esos umbrales.
"""
import json
import sys
import time
import urllib.request

RIOS = {  # nombre: (lat, lon, ubigeo de provincia afectada)
    "Tumbes": (-3.57, -80.44, "2401"), "Zarumilla": (-3.48, -80.25, "2403"), "Chira": (-4.89, -80.69, "2006"),
    "Piura": (-5.18, -80.63, "2001"), "La Leche": (-6.47, -79.85, "1403"), "Chancay-Lambayeque": (-6.64, -79.39, "1401"),
    "Jequetepeque": (-7.25, -79.42, "1304"), "Moche": (-8.13, -78.98, "1301"), "Santa": (-8.97, -78.62, "0218"),
    "Huaura": (-11.10, -77.60, "1508"), "Chillón": (-11.86, -77.12, "1501"), "Rímac": (-11.94, -76.70, "1501"),
    "Lurín": (-12.11, -76.81, "1501"), "Cañete": (-12.96, -76.14, "1505"), "Ica": (-14.06, -75.73, "1101"),
    "Camaná-Majes": (-16.60, -72.70, "0402"), "Amazonas": (-3.74, -73.24, "1601"), "Huallaga": (-5.89, -76.10, "1602"),
    "Ucayali": (-8.38, -74.53, "2501"), "Mantaro": (-11.52, -75.90, "1208"),
}
API = "https://flood-api.open-meteo.com/v1/flood"


def get(url):
    for intento in range(6):
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                return json.load(r)
        except Exception as e:
            print("  reintento:", type(e).__name__, getattr(e, "code", ""), flush=True)
            time.sleep(60 * (intento + 1))
    raise RuntimeError("sin respuesta")


def percentil(xs, q):
    xs = sorted(xs)
    k = (len(xs) - 1) * q
    i = int(k)
    return xs[i] + (xs[min(i + 1, len(xs) - 1)] - xs[i]) * (k - i)


def main(zonas_json, salida):
    zonas = {z["ubigeo"]: z for z in json.load(open(zonas_json, encoding="utf-8"))}
    out = []
    for nombre, (lat, lon, prov) in RIOS.items():
        pts = [(round(lat + dy * 0.05, 3), round(lon + dx * 0.05, 3)) for dy in range(-3, 4) for dx in range(-3, 4)]
        d = get(f"{API}?latitude={','.join(str(p[0]) for p in pts)}&longitude={','.join(str(p[1]) for p in pts)}"
                "&daily=river_discharge&past_days=30&forecast_days=1")
        medias = [(sum(x or 0 for x in r["daily"]["river_discharge"]) / len(r["daily"]["river_discharge"]), p)
                  for r, p in zip(d, pts)]
        media, (plat, plon) = max(medias)
        time.sleep(3)
        h = get(f"{API}?latitude={plat}&longitude={plon}&daily=river_discharge&start_date=2019-01-01&end_date=2023-12-31")
        q = [x for x in h["daily"]["river_discharge"] if x is not None]
        out.append({"nombre": nombre, "lat": plat, "lon": plon, "provincia": prov,
                    "provincia_nombre": zonas.get(prov, {}).get("nombre"), "media_mes": round(media, 1),
                    "p50": round(percentil(q, .5), 1), "p90": round(percentil(q, .9), 1),
                    "p95": round(percentil(q, .95), 1), "p99": round(percentil(q, .99), 1), "max": round(max(q), 1)})
        print(f"{nombre:<20} celda {plat},{plon} media mes {media:9.1f}  P95 {out[-1]['p95']:9.1f}  P99 {out[-1]['p99']:9.1f}"
              f"  máx {out[-1]['max']:9.1f}", flush=True)
        time.sleep(5)
    with open(salida, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
