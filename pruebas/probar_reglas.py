"""Banco de pruebas de las reglas: corre los casos fijos (casos_reglas.json) y mide las reglas contra las correcciones
del analista (ejemplos.json). Úsalo antes de subir un cambio de reglas:

    python3 pruebas/probar_reglas.py

Sale con código 1 si algún caso fijo falla. Usa una copia temporal de config.json (no toca los datos del monitor)."""
import importlib.util
import json
import os
import shutil
import sys
import tempfile

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(RAIZ)
tmp = tempfile.mkdtemp(prefix="pruebas-reglas-")
shutil.copy(os.path.join(RAIZ, "config.json"), os.path.join(tmp, "config.json"))
os.environ["DATA_DIR"] = tmp
sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("srv", os.path.join(RAIZ, "server.py"))
srv = importlib.util.module_from_spec(spec)
spec.loader.exec_module(srv)

casos = json.load(open(os.path.join(RAIZ, "pruebas", "casos_reglas.json"), encoding="utf-8"))
fallos = []
for c in casos["entidades"]:
    r = srv.detectar_bancos(c["texto"], c.get("es_peru", False))
    if sorted(r) != sorted(c["espera"]):
        fallos.append(f"entidad · «{c['texto'][:70]}» → {r}, se esperaba {c['espera']}")
for c in casos["cita"]:
    r = srv.detectar_bancos(c["texto"] + " " + c["contexto"], False)
    if sorted(r) != sorted(c["espera"]):
        fallos.append(f"cita · «{c['texto'][:70]}» → {r}, se esperaba {c['espera']}")
for c in casos["ciber"]:
    ev = srv.evaluar_alerta_ciber(c["texto"], c.get("cuenta_peruana", False))
    r = None if ev is None else sorted(ev["entidades"])
    if r != (None if c["espera"] is None else sorted(c["espera"])):
        fallos.append(f"ciber · «{c['texto'][:70]}» → {ev}, se esperaba {c['espera']}")
for c in casos.get("prensa", []):  # una nota de prensa avisa solo si describe una falla del servicio
    if srv._prensa_es_falla(c["texto"]) != c["espera"]:
        fallos.append(f"prensa · «{c['texto'][:70]}» → {not c['espera']}, se esperaba {c['espera']}")
for c in casos.get("nivel_ciber", []):  # circulares genéricas de cuentas comunitarias: Medio
    if srv._nivel_ciber(c) != c["espera"]:
        fallos.append(f"nivel ciber · «{c['texto'][:70]}» → {srv._nivel_ciber(c)}, se esperaba {c['espera']}")
for c in casos.get("respuesta", []):  # una respuesta a un cliente («Re @…», «@…») no es un comunicado general
    if srv._es_respuesta(c["texto"]) != c["espera"]:
        fallos.append(f"respuesta · «{c['texto'][:70]}» → {not c['espera']}, se esperaba {c['espera']}")
for c in casos.get("prensa_sigue", []):  # la prensa dice que la falla de un caso recién cerrado continúa
    t = srv.normalizar(c["texto"])
    r = bool(srv.PRENSA_SIGUE.search(t)) and not srv.AVISO_RESTABLECIDO.search(t)
    if r != c["espera"]:
        fallos.append(f"prensa sigue · «{c['texto'][:70]}» → {r}, se esperaba {c['espera']}")
for c in casos.get("habla_ciber", []):  # una cuenta referente debe hablar de un incidente
    if srv._habla_de_ciberincidente(c["texto"]) != c["espera"]:
        fallos.append(f"habla ciber · «{c['texto'][:70]}» → {not c['espera']}, se esperaba {c['espera']}")
for c in casos.get("falla_de", []):  # si nombra varios bancos, la caída cuenta solo para el que falla
    r = srv.entidades_con_falla(c["texto"], c["bancos"])
    if set(r) != set(c["espera"]):
        fallos.append(f"falla de · «{c['texto'][:70]}» → {r}, se esperaba {c['espera']}")
srv._ia_ciberincidente = lambda *a, **k: (None, "")  # el filtro sin IA (reglas): reproducible
for i, c in enumerate(casos.get("filtro_ciber", [])):  # lo que entra desde la búsqueda general como ciberincidente
    r = srv.filtrar_ciberincidente(f"prueba-filtro-{i}", c["texto"])[0]
    if r != c["espera"]:
        fallos.append(f"filtro ciber · «{c['texto'][:70]}» → {r}, se esperaba {c['espera']}")
# Regla de interrupción y de patrones del reporte (casos sintéticos: cuándo es una caída y cuándo son casos aislados)
from datetime import datetime, timedelta, timezone
H = datetime(2026, 11, 3, 20, 30, tzinfo=timezone.utc)


def fila(min_antes, autor, texto="no puedo entrar a la app", tipo="", cats=("App / canales caídos",), queja=1,
         fuente="X", b="Interbank"):
    return {"id": autor + str(min_antes), "_bancos": [b], "_cats": set(cats), "_meta": {"tipo": tipo} if tipo else {},
            "es_queja": queja, "_autor": autor, "texto": texto, "fecha": srv.iso(H - timedelta(minutes=min_antes)),
            "fuente": fuente}


interrupciones = [
    ("2 quejas sueltas", [fila(200, "a"), fila(20, "b")], "aislado"),
    ("5 quejas repartidas en 5 h", [fila(300 - i * 60, "u%d" % i) for i in range(5)], "aislado"),
    ("4 usuarios en 40 min", [fila(50 - i * 10, "u%d" % i) for i in range(4)], "Grave"),
    ("3 usuarios en 1 h + prensa", [fila(50, "a"), fila(40, "b"), fila(30, "c"),
                                    fila(25, "rpp", "Se cae la app de Interbank", "noticia", fuente="Noticias")], "Crítico"),
    ("3 usuarios en 2 redes", [fila(50, "a"), fila(40, "b", fuente="Facebook"), fila(30, "c")], "Crítico"),
    ("7 usuarios en 1 h", [fila(55 - i * 7, "u%d" % i) for i in range(7)], "Crítico"),
    ("comunicado oficial", [fila(30, "interbank", "Estamos presentando intermitencia en nuestra app", "oficial", queja=0)],
     "Crítico"),
    ("mantenimiento anunciado + 4 usuarios",
     [fila(60, "interbank", "Hoy realizaremos un mantenimiento programado de nuestra app", "oficial", queja=0)]
     + [fila(50 - i * 10, "u%d" % i) for i in range(4)], "Normal"),
    ("2 usuarios + un medio en Facebook (el medio no es un usuario)",
     [fila(50, "a"), fila(40, "b"), fila(30, "dsnnoticias", "Clientes de Interbank reportan fallas", fuente="Facebook")], "aislado"),
    ("un usuario repite 6 veces", [fila(50 - i * 5, "mismo") for i in range(6)], "aislado"),
]
for nombre, filas_, espera in interrupciones:
    v = srv.evaluar_interrupcion("Interbank", filas_, H)
    if (v or {}).get("nivel") != espera:
        fallos.append(f"interrupción · {nombre} → {v and v['nivel']}, se esperaba {espera}")
fraudes = [fila(100 - i * 10, "u%d" % i, t, cats=("Fraude / seguridad",), b="Yape") for i, t in enumerate(
    ["me cobraron con un QR falso", "pagué con QR y era falso", "QR trucado", "me robaron por un link", "cargo no reconocido"])]
if (srv.evaluar_patron("Yape", fraudes, "Fraude / seguridad", "Fraudes") or {}).get("nivel") != "En seguimiento" or \
        srv.evaluar_patron("Yape", fraudes[:2], "Fraude / seguridad", "Fraudes") is not None:
    fallos.append("patrón · fraude: 5 usuarios debe ser 'En seguimiento' y 2 usuarios, sin patrón")
for x, ref, espera in [(2, 1, "="), (4, 1, "↑"), (96, 80, "="), (96, 60, "↑"), (5, 20, "↓")]:
    if srv._flecha(x, ref) != espera:
        fallos.append(f"flecha · {x} frente a {ref} → {srv._flecha(x, ref)}, se esperaba {espera}")
# 20/12/2026: BBVA en rojo solo por comentarios sobre la caída de Interbank
ajenos = [{**fila(50 - i * 10, "u%d" % i, t, fuente=f), "_bancos": ["Interbank", "BBVA Perú"]} for i, (t, f) in enumerate([
    ("Se cayó Interbank, mañana me voy al BBVA", "X"), ("ni BBVA falla tanto como Interbank", "X"),
    ("Interbank no funciona. Que bueno que tengo BBVA", "Facebook")])]
if srv.evaluar_interrupcion("BBVA Perú", ajenos, H) is not None or \
        (srv.evaluar_interrupcion("Interbank", ajenos, H) or {}).get("nivel") != "Crítico":
    fallos.append("interrupción · la caída de Interbank no debe contar para BBVA")
# 25/12/2026 · auditoría de avisos: reaperturas, comentarios sobre un ataque, SBS etiquetada, «Sigue» y FEN repetido
avisos = []
_t, _h = datetime.now(timezone.utc).timestamp(), 3600
for nombre, abierto, cerrado, extra, espera in [
        ("recaída a las 3 h", 5, 3, {}, True), ("vuelve a las 11 h", 23, 11, {}, False),
        ("vuelve a las 3 h de un caso de 5 días", 117, 3, {}, False), ("recaída tras el restablecimiento", 8, 2, {"restablecido": _t - 2 * _h}, True)]:
    id_ = srv.caso_abrir("Interbank", "prueba", "prueba|" + nombre, "Medio", fecha=datetime.fromtimestamp(_t - abierto * _h, timezone.utc))
    avisos.append((nombre, srv._reabre_caso({"caso": id_, "cerrado": _t - cerrado * _h, **extra}, _t, {}), espera))
for texto, espera in [("Nadie desconecta sus servidores por un hackeo cualquiera", True),
                      ("Interbank: BCR determina que el banco no activó el protocolo ante el ciberataque", True),
                      ("La caída de Interbank fue un ciberataque con IA", True),
                      ("No puedo entrar a la app, seguro los hackearon", False), ("Interbank sigue caído tras el ciberataque", False),
                      ("no funciona la app de Interbank", False)]:
    avisos.append(("ataque · " + texto, srv._solo_ataque(texto), espera))
fila_ = lambda bancos, texto, queja: {"bancos": json.dumps(bancos), "texto": texto, "es_queja": queja, "categorias": "[]"}
avisos += [("SBS etiquetada en una queja", srv._bancos_de(fila_(["Interbank", "SBS"], "@interbank me cobraron doble @SBSPERU", 1)), ["Interbank"]),
           ("queja solo de la SBS", srv._bancos_de(fila_(["SBS"], "la SBS no responde mi reclamo", 1)), ["SBS"]),
           ("SBS solo etiquetada en una crítica", srv._bancos_de(fila_(["Interbank", "SBS"], "Los odio @interbank @SBSPERU", 0)), ["Interbank"]),
           ("crítica a la SBS", srv._bancos_de(fila_(["Interbank", "SBS"], "@interbank ¿y dónde está la SBS?", 0)), ["Interbank", "SBS"]),
           ("sigue: 20 a 25 usuarios", srv._crecio(25, 20), False), ("sigue: 20 a 31 usuarios", srv._crecio(31, 20), True)]
for texto, fuente, espera in [
        ("El incidente contra Interbank evidencia los desafíos ante el uso de inteligencia artificial https://www.medio.com/nota", "X", "noticia"),
        ("Interbank reconoce que sufrió un ataque con IA", "YouTube", "noticia"),
        ("¡INTERBANK PODRÍA RECIBIR MULTA DE S/357,500! El BCRP advirtió que no reportó el ciberataque", "X", "reaccion"),
        ("Los influencers del Interbank mientras hackeaban el banco…", "X", "reaccion"),
        ("tmr otra vez no funciona interbank", "X", "queja"), ("No se puede pagar plin de Interbank desde yape", "X", "queja"),
        ("la app de @interbank sigue SIN FUNCIONAR, no dicen si los han hackeado", "X", "queja"),
        ("Interbank, arreglen su aplicación. Estoy en el extranjero y no puedo acceder a mi cuenta", "X", "queja"),
        ("después de su hackeo han hecho uso de mi cuenta de ahorros", "X", "queja"), ("se cayó interbank?", "X", "queja"),
        ("Hola Arturo, también hay problemas para entrar al aplicativo del BCP. Te informo que somos muchos afectados", "YouTube comentario", "queja")]:
    avisos.append(("naturaleza · " + texto, srv.naturaleza(texto, {"tipo": "comentario"} if "comentario" in fuente else {}, "alguien", fuente), espera))
for args, espera in [((0, 0, "x", "{}", "a", "X"), ""), ((1, 0, "no funciona la app de Interbank", "{}", "a", "X"), "queja"),
                     ((1, 0, "Interbank sufrió un ataque", '{"tipo": "noticia"}', "RPP", "Noticias"), "noticia"),
                     ((1, 0, "Los influencers mientras hackeaban el banco", None, "a", "X"), "reaccion"),
                     ((1, 1, "Los influencers mientras hackeaban el banco", None, "a", "X"), "queja"),  # lo corrigió el analista
                     ((1, 1, "Interbank sufrió un ataque", '{"tipo": "noticia"}', "RPP", "Noticias"), "noticia")]:
    avisos.append((f"marca de naturaleza · {args}", srv._naturaleza_marca(*args), espera))
_c = srv.db()
avisos.append(("función SQL naturaleza()", _c.execute(
    "SELECT naturaleza(1, 0, 'Hoy 17 de diciembre sigue de baja el app', '{}', 'a', 'X')").fetchone()[0], "queja"))
_c.close()
avisos.append(("el reporte periódico traduce el nivel", srv.NIVEL_AVISO.get("Crítico"), "Crítico"))
_fen = lambda txt, p="Huaico", lugar=None: [{"peligro": p, "nivel": "Grave", "noticias": [{"texto": txt}], "indeci": [{"lugar": lugar}] if lugar else []}]
_ya = srv._fen_estado(_fen("Huaico en Puno deja desaparecidos"))
avisos += [("FEN · seguimiento", srv._fen_es_nuevo(_ya, _fen("Rescatan cuerpos tras huaico en Puno")), False),
           ("FEN · segundo huaico", srv._fen_es_nuevo(_ya, _fen("Un segundo huaico golpea Puno")), True),
           ("FEN · otro distrito", srv._fen_es_nuevo(_ya, _fen("x", lugar="Acora")), True),
           ("FEN · otro peligro", srv._fen_es_nuevo(_ya, _fen("x", "Inundación")), True)]
for nombre, r, espera in avisos:
    if r != espera:
        fallos.append(f"avisos · {nombre} → {r}, se esperaba {espera}")
total = len(avisos) + len(casos["entidades"]) + len(casos["cita"]) + len(casos["ciber"]) + len(casos.get("prensa", [])) + \
    len(casos.get("nivel_ciber", [])) + len(interrupciones) + 1 + 5 + \
    sum(len(casos.get(k, [])) for k in ("respuesta", "prensa_sigue", "habla_ciber", "filtro_ciber", "falla_de")) + 1
print(f"Casos fijos: {total - len(fallos)}/{total} correctos")
for f in fallos:
    print("  ✗", f)

# Contra las correcciones del analista: ¿las reglas (sin IA) coinciden con lo que él decidió?
try:
    ejemplos = json.load(open(os.path.join(RAIZ, "ejemplos.json"), encoding="utf-8"))
except (OSError, ValueError):
    ejemplos = []
if ejemplos:
    rel = [e for e in ejemplos if e.get("relevante") and e.get("entidades")]
    reconoce = sum(1 for e in rel if set(e["entidades"]) & set(srv.detectar_bancos(e["texto"], True)))
    filtra = [e for e in ejemplos if not e.get("relevante")]
    descarta = sum(1 for e in filtra if srv.es_ruido(e["texto"]) or not srv.es_relevante(e["texto"]))
    con_queja = [e for e in rel if "queja" in e]
    acierto_queja = sum(1 for e in con_queja if bool(srv.clasificar(e["texto"])[0]) == bool(e["queja"]))
    print(f"Correcciones del analista ({len(ejemplos)}):")
    print(f"  · entidad reconocida por las reglas en {reconoce}/{len(rel)} relevantes ({100 * reconoce // max(len(rel), 1)}%)")
    print(f"  · queja / no queja igual que el analista en {acierto_queja}/{len(con_queja)} ({100 * acierto_queja // max(len(con_queja), 1)}%)")
    print(f"  · no relevantes que las reglas ya descartan solas: {descarta}/{len(filtra)} (el resto lo filtra la IA)")
shutil.rmtree(tmp, ignore_errors=True)
sys.exit(1 if fallos else 0)
