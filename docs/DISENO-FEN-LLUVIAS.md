# Diseño: Monitoreo de lluvias y afectación operativa por el FEN

**Estado:** diseño para implementar (versión 1, 04/12/2026).
**Ejecutor:** otro modelo, sobre este mismo repositorio (`server.py` + `index.html`).
**Responsable:** Adrián Becerra, Riesgo Operacional (SBS).

---

## 1. Objetivo

Agregar al monitor un **marco de vigilancia de afectación operativa por el Fenómeno El Niño (FEN)**. Debe permitir saber, en tiempo real y en forma histórica, **dónde llueve de forma irregular** en el Perú y qué entidades supervisadas pueden verse afectadas. Los peligros cubiertos son lluvias intensas, huaicos, inundaciones, desbordes y deslizamientos.

Cada dato debe llevar una de tres etiquetas, y nunca se mezclan:

| Etiqueta | Qué es | Horizonte | Ejemplo |
|---|---|---|---|
| **Hecho** | Algo que ya ocurrió o se está midiendo | pasado y ahora | 85 mm en 24 h en Sullana; INDECI reporta huaico en Chosica; varios usuarios en X dicen que la agencia está inundada |
| **Predicción** | Pronóstico de corto plazo | 0 a 7 días | Aviso SENAMHI nivel naranja para Piura; peligro de movimientos en masa a 48 h |
| **Proyección** | Escenario estacional o del FEN | semanas a meses | ENFEN en "Alerta de El Niño costero"; ICEN extraordinario; lluvias sobre lo normal en EFM |

**Contexto que justifica la urgencia:** el archivo ICEN del IGP (`http://met.igp.gob.pe/datos/ICEN.txt`) muestra valores de **3.38 (jul), 3.98 (ago) y 4.50 (sep 2026)**. Con la definición operativa del ENFEN, más de 3.0 correspondería a un evento costero **extraordinario**. El implementador debe confirmar los umbrales en la nota técnica del ENFEN antes de rotular niveles.

---

## 2. Principios (heredados del monitor: no romperlos)

1. **Servidor chico:** e2-micro con 952 MB de RAM, 1 CPU compartida y un contenedor `monitor` con límite de 700 MB.
   - Nada de geopandas, GDAL ni rasters en memoria.
   - El trabajo pesado se hace una vez y fuera de línea (climatología y simplificación de mapas), y se guarda como tablas o archivos pequeños.
   - Las capas raster oficiales (WMS) se pintan **directo desde el navegador**, sin pasar por el servidor.
2. **Mismo patrón de fuentes:** cada fuente se registra en `FUENTES` (`server.py:3384`) y usa `ejecutar_rutas` (`server.py:1185`) con rutas activo-activo y respaldo.
   - Usa los estados estándar (Activo, Con fallas, En pausa, Inactivo, En reserva), `EnEspera` (`server.py:1073`) cuando una ruta no consulta por ritmo, y límites de tiempo por ruta (`limite_ruta_seg` en `config.json`).
3. **Gratis primero.** Todas las fuentes propuestas son gratuitas. Si alguna tiene cupo, se registra en `_CFG_PROV`, `ritmo_proveedores()` y Mantenimiento.
4. **Casos y avisos existentes:** se reutilizan `caso_abrir` / `caso_abierto` (`server.py:4455`), `enviar_notificacion` con `caso` y `huella` (compuerta de valor `_aporta`, `server.py:3896`), `NIVELES` y `NIVEL_ESCALA` (`["Informativo","Leve","Medio","Grave","Crítico"]`).
   - Solo se avisa cuando algo **cambia**: sube el nivel o pasa de Predicción a Hecho.
   - El canal es solo el celular (ntfy). Teams fue retirado.
5. **Disponibilidad y mantenimiento:** toda fuente nueva aparece en `registrar_disponibilidad()` (`server.py:3465`) y puede retirarse con «Dar mantenimiento» si lleva más de 40 días sin funcionar.
6. **Nada se marca como "cerrado" por fallar:** una ruta que falla queda en pausa y se reintenta.

---

## 3. Unidad geográfica

- **Clave:** el **ubigeo INEI**. Son 25 departamentos (incluido Callao), 196 provincias y unos 1,874 distritos.
- **Mapas base:** el repositorio `juaneladio/peru-geojson` (verificado en GitHub, último cambio en 2016) trae `peru_departamental_simple.geojson`, `peru_provincial_simple.geojson` y `peru_distrital_simple.geojson`.
  - Verificar que traiga el campo de ubigeo y que los distritos nuevos posteriores a 2016 no falten. Si faltan, se asignan a su provincia.
  - Simplificar con mapshaper (fuera del servidor) a menos de **300 KB** para provincias y menos de **1.5 MB** para distritos.
  - Servir como estáticos comprimidos con gzip. Los distritos se cargan solo al acercar el zoom.
- **Puntos de cálculo:** un punto representativo por **provincia** (196), que puede ser el centroide o la capital de provincia. Se agregan los distritos con alta exposición operativa (sección 7).
  - Las consultas a modelos de lluvia se hacen sobre estos puntos, no sobre los 1,874 distritos.
- **Región natural:** costa, sierra o selva para cada provincia (tabla fija). Cambia los umbrales: en la costa norte, 20 mm en 24 h ya es extraordinario; en la selva no.
- **Nomenclátor:** diccionario de nombres para ubicar textos (X, noticias, INDECI) → ubigeo.
  - Incluye departamento, provincia y distrito, sin tildes y con alias como "Chosica" → Lurigancho, "Huaycán", "Carapongo" o "Punta Hermosa".
  - **Desambiguación:** si un nombre existe en varios lugares (por ejemplo, "San Martín" o "Santa Rosa"), se exige otra pista (departamento o provincia en el mismo texto) o se toma el de mayor población. Si no hay pista, el texto se registra a nivel departamento.

---

## 4. Fuentes de datos

Todas fueron verificadas el 04/12/2026 desde este equipo, salvo las marcadas con ⚠.

### 4.1 Hechos (lo observado)

| Fuente | Qué aporta | Acceso | Frecuencia | Nota |
|---|---|---|---|---|
| **Open-Meteo Forecast**, con `past_days` | Lluvia de las últimas horas y días por punto (modelo, no estación) | `api.open-meteo.com/v1/forecast` ✅ sin clave; admite varias coordenadas en una llamada | cada 1 h | Base del "ahora". Revisar los términos de uso: el plan gratuito es para uso no comercial; si no aplica, contratar o autoalojar |
| **Open-Meteo Archive** (ERA5) | Histórico diario desde 1940 y **climatología** | `archive-api.open-meteo.com/v1/archive` ✅ | 1 vez al día (2 a 5 días de retraso) | Para el histórico y las normales |
| **CHIRPS** (CHC UCSB) | Lluvia diaria satelital a 0.05° | `data.chc.ucsb.edu/products/CHIRPS/` ✅ | diaria o péntada | Opcional en fase 2; los archivos son grandes, conviene procesarlos fuera del servidor |
| **GPM IMERG Early** (NASA) | Lluvia satelital cada 30 min, con unas 4 h de retraso | requiere cuenta gratuita de NASA Earthdata ⚠ | 1 h | Opcional; Adrián crea la cuenta |
| **SENAMHI, estaciones automáticas** | Lluvia medida en estaciones | páginas de datos hidrometeorológicos ⚠ (scraping) | 1 h | Mejor dato, pero frágil; fase 4 |
| **INDECI, COEN** | **Reportes de peligro inminente e informes de emergencia** por distrito | `portal.indeci.gob.pe/emergencias/` ✅ | cada 15 min | El listado trae títulos como «REPORTE DE PELIGRO INMINENTE N.º 0151 – 4/12/2026 … POR LLUVIAS INTENSAS EN EL DISTRITO DE NICOLÁS DE PIÉROLA – A…» con un PDF por evento. Del título se extraen tipo de peligro, distrito, departamento y fecha; el PDF solo se lee si hace falta |
| **Noticias** (ya monitoreadas) | Hechos reportados por medios | rutas existentes | existente | Filtrar por el léxico de peligros (sección 5) |
| **X: comentarios y publicaciones** | Testimonios en tiempo real: lluvia, huaico, inundación, agencias o cajeros afectados | rutas existentes: Nitter, RSSHub, twitterapi.io (respaldo) | ver sección 6 | Pedido explícito de Adrián |
| **Quejas bancarias del monitor** | Fallas de servicio de las entidades | tabla `items` | existente | Se cruzan por lugar con los eventos (sección 7) |

### 4.2 Predicción (0 a 7 días)

| Fuente | Qué aporta | Acceso | Frecuencia |
|---|---|---|---|
| **SENAMHI, avisos meteorológicos** | Avisos por zona con nivel amarillo, naranja o rojo | Página `senamhi.gob.pe/?p=aviso-meteorologico` ✅. GeoServer `idesep.senamhi.gob.pe/geoserver` ✅ con capas `g_100_01:avisoNNN` y una capa «AVISO METEOROLÓGICO NACIONAL - V2». ⚠ El nombre WFS `g_aviso:view_aviso_v2` fue rechazado: obtener el nombre exacto con `DescribeFeatureType` o usar WMS `GetFeatureInfo` en los 196 puntos | cada 30 min |
| **SENAMHI, peligro de movimientos en masa por lluvias intensas** | Peligro de huaicos y deslizamientos a 24, 48, 72, 96, 120, 144 y 168 h | Capas WMS `g_04_08:04_08_00X_03_000_522_0000_00_00` ✅ | cada 3 h (WMS en el mapa; `GetFeatureInfo` en los puntos para alertas) |
| **Open-Meteo Forecast** | Lluvia pronosticada por hora y día hasta 16 días, con probabilidad | ✅ | cada 1 h |
| **Open-Meteo Flood** (GloFAS) | Caudal pronosticado de ríos y riesgo de desborde | `flood-api.open-meteo.com/v1/flood` ✅ | cada 6 h, en puntos de ríos críticos (Piura, Chira, Tumbes, Rímac, Chillón, Lurín, Santa, Moche, Jequetepeque, La Leche, Zarumilla…) |
| **CENEPRED, SIGRID** | Escenarios de riesgo por lluvias por distrito | `sigrid.cenepred.gob.pe/sigridv3/` ✅ (servicios por verificar ⚠) | al publicarse |

### 4.3 Proyección (FEN y estacional)

| Fuente | Qué aporta | Acceso | Frecuencia |
|---|---|---|---|
| **IGP, ICEN** | Índice Costero El Niño mensual | `http://met.igp.gob.pe/datos/ICEN.txt` ✅ (columnas: año, mes, valor) | 1 vez al día (cambia mensualmente) |
| **NOAA CPC, Niño 1+2 semanal** | Anomalía semanal de temperatura del mar frente a Perú y Ecuador | `cpc.ncep.noaa.gov/data/indices/wksst9120.for` ✅ | 1 vez al día |
| **ENFEN, comunicado oficial** | Estado del sistema de alerta (No activo, Vigilancia o Alerta de El Niño o La Niña costeros) y magnitud esperada | `enfen.imarpe.gob.pe` responde **403 a programas** ⚠. Alternativas: la publicación en gob.pe, noticias que citan el comunicado, o carga manual en el panel | cada 6 h |
| **Open-Meteo Seasonal** | Anomalía de lluvia pronosticada para los próximos meses | `seasonal-api.open-meteo.com/v1/seasonal` ✅ | 1 vez a la semana |
| **SENAMHI, anomalía de precipitación decadal** | Mapa oficial de anomalías por década | capas WMS `g_04_02:04_02_00X…` ✅ | al publicarse (solo para el mapa) |
| **SENAMHI, lluvias en Niños históricos** | Precipitación de los eventos 1982-83, 1997-98, 2017, 2023 y 2024 por trimestre | capas WMS `g_02_0X:…` ✅ | estático (escenarios análogos) |

---

## 5. Cómo se define "lluvia irregular"

### 5.1 Climatología (se calcula una vez, fuera de línea)

- Para cada uno de los 195 puntos y cada mes se descarga la lluvia diaria de **1991 a 2020** de **NASA POWER** (reanálisis MERRA-2, una consulta por punto, sin clave). *Cambio en la implementación:* el plan gratuito de Open-Meteo cuenta 30 años diarios como ~780 consultas por punto, lo que tomaría más de dos semanas.
- Se guarda en la tabla `clima_normales`:
  - normal mensual (mm);
  - percentiles diarios P75, P90, P95 y P99 de los días con lluvia;
  - acumulado normal de 3 y 7 días.
- Se ejecuta como script aparte (`scripts/clima_normales.py`) y su resultado, unos 2,352 registros, se copia al servidor.

### 5.2 Indicadores por punto (se recalculan cada hora)

| Indicador | Cálculo |
|---|---|
| `p24` | lluvia de las últimas 24 h, comparada con los percentiles del mes |
| `a3`, `a7` | acumulado de 3 y 7 días, como % de la normal del periodo |
| `racha` | días consecutivos por encima de P75 |
| `anom_mes` | acumulado del mes contra la normal (%) |
| `pron24`, `pron72` | lluvia pronosticada contra los percentiles |

### 5.3 Clases de intensidad

- **Moderada:** p24 ≥ P90, o a3 ≥ 200 % de la normal.
- **Fuerte:** p24 ≥ P95, o a3 ≥ 300 %.
- **Extrema:** p24 ≥ P99, o a7 ≥ 400 %, o racha ≥ 4 días.
- **Piso absoluto por región**, para la costa árida, donde los percentiles son casi cero:
  - costa: al menos 10 mm/24 h para Moderada, 20 para Fuerte y 40 para Extrema;
  - sierra: 15, 25 y 40;
  - selva: 40, 60 y 90.
- Los umbrales van en `config.json` → `fen.umbrales` y se pueden editar desde el panel.

---

## 6. X: comentarios y publicaciones como hechos

Es el **sensor humano en tiempo real** y sirve para confirmar que un pronóstico se convirtió en un hecho.

### 6.1 Búsquedas (grupo nuevo, separado de las búsquedas bancarias)

- **Peligro:** `(lluvia OR lluvias OR huaico OR huayco OR inundación OR inundado OR desborde OR "se desbordó" OR deslizamiento OR "activación de quebrada" OR aniego OR "lluvia intensa" OR granizada) lang:es`, con contexto de Perú (`peru OR perú OR` y nombres de los departamentos priorizados).
- **Afectación operativa:** `(agencia OR oficina OR cajero OR "agente BCP" OR "agente Interbank" OR "agente BBVA" OR Yape OR "banca móvil") (inundada OR inundado OR cerrada OR "sin luz" OR "sin señal" OR huaico OR lluvia)`.
- **Cuentas oficiales a seguir.** Verificar los handles exactos antes de usarlos:
  - SENAMHI (@Senamhiperu ⚠), INDECI (⚠), COEN (⚠);
  - municipalidades y gobiernos regionales de las zonas en alerta;
  - medios regionales del norte.
- **Rutas:** las mismas de X (`_rsshub_buscar`, Nitter y twitterapi.io de respaldo) con **cupo y ritmo propios**:
  - **Normal:** cada 30 min.
  - **Caso FEN abierto en Grave o Crítico:** cada 10 min, solo para las zonas de esos casos (se agregan los nombres del lugar a la consulta).
  - **twitterapi.io:** solo si fallan las rutas gratuitas, con un tope mensual aparte (`fen_x.max_llamadas_mes`).

### 6.2 Procesamiento de cada publicación

1. **Ubicación:** se buscan nombres del nomenclátor en el texto. Si no hay ninguno, se intenta con la ubicación del perfil, aunque es poco fiable, y queda marcada así.
2. **Peligro:** se clasifica como lluvia, huaico, inundación, desborde, deslizamiento u otro, con léxico; la IA lo hace cuando hay ambigüedad.
3. **Afectación operativa:** se detecta si menciona una entidad supervisada, una agencia, un cajero o un agente. Se reutiliza el detector de entidades `BANCOS`.
4. **Evidencia:** se registra si trae foto o video, cuántos usuarios distintos hablan de la misma zona en 3 h y si alguna cuenta es oficial.
5. **Ruido a descartar:**
   - "lluvia de goles", "llueven críticas" y otros usos figurados;
   - noticias de otros países;
   - retuits sin texto.

### 6.3 Certeza que aporta X

| Situación | Certeza |
|---|---|
| 1 usuario | Rumor |
| 3 o más usuarios distintos en la misma zona y 3 h | Reportado |
| Con foto o video de varios usuarios, o un medio | Corroborado |
| Cuenta oficial (INDECI, SENAMHI, municipio) o informe INDECI | Confirmado |

Es la misma escala `ESTADOS_CIBER` que ya usa el monitor (`server.py:6339`).

---

## 7. Exposición operativa

Es el corazón del enfoque de Riesgo Operacional: cruza dónde llueve con dónde opera cada entidad.

- **Tabla `exposicion`** (`ubigeo`, `entidad`, `tipo_punto`, `cantidad`, `fecha_corte`), con estos tipos de punto:
  - oficina o agencia;
  - cajero;
  - agente corresponsal;
  - centro de datos;
  - sede de transporte de valores;
  - centro de contacto.
- **Origen:** dato **interno de la SBS** que Adrián carga en un CSV o Excel desde ⚙ Configuración → "Exposición operativa". No se descarga de internet. Si no hay archivo, el sistema funciona igual sin el componente de exposición.
- **Quejas georreferenciadas:** a los `items` del monitor se les extrae el lugar con el nomenclátor, como en la sección 6.2 paso 1, y se guarda `ubigeo` en `meta`. Así se pueden contar las quejas de una entidad en una zona afectada; por ejemplo, "BCP: 12 quejas de agencia cerrada en Piura en las últimas 6 h".
- **Índice de exposición por zona:** suma ponderada de puntos de atención (con pesos en `config.json`) y alcance poblacional. Resultado: Baja, Media o Alta.

---

## 8. Motor de alertas

### 8.1 Evento FEN como caso

- **Clave:** `fen|<ubigeo provincia>|<peligro>`, donde el peligro es `lluvia`, `huaico_deslizamiento`, `inundacion_desborde` o `proyeccion`.
- **Tema:** `FEN · Lluvias`, `FEN · Huaicos` o `FEN · Inundaciones`. Entidad: nombre de la zona, por ejemplo "Piura · Sullana".
- Si varias provincias vecinas tienen el mismo peligro el mismo día, se pueden **unir** con `caso_unir`. Se ofrece como sugerencia en el panel, no en automático.

### 8.2 Estados del caso (avanzan, no retroceden)

`Vigilancia` (Proyección) → `Aviso` (Predicción) → `Ocurriendo` (Hecho medido) → `Confirmado` (Hecho reportado por INDECI, un medio o X corroborado) → `Afectación operativa` (Hecho confirmado y entidades o quejas en la zona) → cierre.

**Cierre automático:** 48 h sin lluvia anómala ni hechos nuevos, y sin aviso vigente. El analista puede reabrirlo.

### 8.3 Nivel: matriz intensidad × certeza × exposición

| Intensidad \ Certeza | Proyección | Predicción | Ocurriendo / Reportado | Confirmado |
|---|---|---|---|---|
| Moderada / aviso amarillo | Informativo | Informativo | Leve | Medio |
| Fuerte / aviso naranja | Informativo | Leve | Medio | Grave |
| Extrema / aviso rojo / peligro alto de movimientos en masa | Leve | Medio | Grave | Crítico |

**Agravantes** (cada uno sube un nivel, hasta Crítico):
- exposición Alta;
- 5 o más quejas bancarias en la zona en 6 h;
- desborde pronosticado por GloFAS en un río crítico;
- el ENFEN en "Alerta" con magnitud fuerte o extraordinaria.

Se implementa como `evaluar_fen(...)`, al estilo de `evaluar_ciber` (`server.py:6358`), y devuelve `(nivel, estado, motivos)`.

### 8.4 Cuándo avisar al celular

- **Al abrir** con Medio o más.
- **Al avanzar de estado.** En especial de Aviso a Ocurriendo, y de Confirmado a Afectación operativa.
- **Al subir de nivel.**
- **Al cerrar.**
- **Recordatorio:** solo si el caso sigue en Grave o Crítico, cada 6 h y pasando por la compuerta `_aporta`.
- **Formato:** igual al de los avisos actuales (`tipo="FEN"`, `nivel`, `caso`, `huella`).
  - Cada línea va etiquetada como **[Hecho]**, **[Predicción]** o **[Proyección]**.
  - Incluye fuentes y enlace al mapa centrado en la zona (`/#fen=<ubigeo>`).
- **Resumen diario FEN a las 07:00 de Lima:**
  - estado del ENFEN, ICEN y Niño 1+2;
  - casos abiertos por nivel;
  - pronóstico de 72 h de las zonas expuestas;
  - hechos de las últimas 24 h.

---

## 9. Mapa del Perú (pestaña nueva «FEN y lluvias»)

- **Tecnología:** Leaflet desde cdnjs, con versión fija y antigua, más teselas base claras y oscuras (CARTO u OSM; revisar los términos de uso).
  - Las capas WMS de SENAMHI se piden directo a `idesep.senamhi.gob.pe/geoserver/wms`.
  - Las capas propias son GeoJSON con los colores calculados en el servidor.
- **Capas que se pueden encender y apagar:**
  1. **Lluvia observada:** coropleta por provincia con 24 h, 72 h y 7 días en mm, o como anomalía (% de la normal o percentil). Por defecto: anomalía de 72 h.
  2. **Pronóstico:** 24, 48 y 72 h, en mm o percentil.
  3. **Avisos SENAMHI:** WMS.
  4. **Peligro de movimientos en masa:** WMS de 24 a 168 h, con selector de horizonte.
  5. **Caudales GloFAS:** puntos en ríos críticos, coloreados por umbral.
  6. **Hechos:** puntos con icono según tipo (INDECI, noticia, X), agrupados por zona, con el texto y el enlace.
  7. **Exposición:** puntos de atención por distrito, en burbujas.
  8. **Casos FEN abiertos:** contorno de las zonas, con el color del nivel.
  9. **Análogos históricos:** WMS de lluvia de los Niños 1997-98, 2017 y 2023, para comparar.
- **Línea de tiempo:** deslizador por día de los últimos 120 días para ver la anomalía histórica, más un selector de eventos pasados guardados.
- **Panel lateral al pulsar una zona:**
  - etiquetas Hecho, Predicción y Proyección separadas;
  - gráfica de lluvia diaria de 30 días contra la normal y el P95;
  - hechos recientes y quejas bancarias de la zona;
  - entidades expuestas.
- **Franja superior FEN:**
  - estado ENFEN, con fecha del comunicado;
  - ICEN del último mes;
  - Niño 1+2 semanal con mini gráfica de 26 semanas;
  - casos FEN abiertos por nivel.
- **Colores y accesibilidad:** seguir las reglas de la guía de gráficos.
  - Escala secuencial de un solo tono para mm.
  - Escala divergente para la anomalía, con gris en el valor normal.
  - Los colores de nivel (`NIVELES`) se reservan para los casos.
  - Leyenda siempre visible, modo oscuro propio y vista en tabla alternativa.
- **Celular:** el mapa ocupa todo el ancho y el panel lateral pasa a hoja inferior.

---

## 10. Datos (SQLite, base actual `/data/quejas.db`)

```sql
CREATE TABLE zonas (ubigeo TEXT PRIMARY KEY, nivel TEXT, nombre TEXT, departamento TEXT, provincia TEXT,
                    lat REAL, lon REAL, region TEXT, alias TEXT);                      -- nivel: dep|prov|dist
CREATE TABLE clima_normales (ubigeo TEXT, mes INTEGER, normal_mm REAL, p75 REAL, p90 REAL, p95 REAL, p99 REAL,
                             normal_3d REAL, normal_7d REAL, PRIMARY KEY (ubigeo, mes));
CREATE TABLE lluvia_obs (ubigeo TEXT, fecha TEXT, mm REAL, fuente TEXT, PRIMARY KEY (ubigeo, fecha, fuente));
CREATE TABLE lluvia_pron (ubigeo TEXT, emitido TEXT, fecha TEXT, mm REAL, prob REAL, fuente TEXT,
                          PRIMARY KEY (ubigeo, fecha, fuente));                      -- solo el último pronóstico
CREATE TABLE avisos_oficiales (id TEXT PRIMARY KEY, fuente TEXT, tipo TEXT, color TEXT, inicio TEXT, fin TEXT,
                               ubigeos TEXT, texto TEXT, url TEXT, visto TEXT);       -- ubigeos: JSON
CREATE TABLE hechos_fen (id TEXT PRIMARY KEY, fecha TEXT, ubigeo TEXT, peligro TEXT, fuente TEXT, certeza TEXT,
                         afecta_entidad TEXT, texto TEXT, url TEXT, caso TEXT);       -- X, INDECI, noticias
CREATE TABLE enso (fecha TEXT, indice TEXT, valor REAL, fuente TEXT, PRIMARY KEY (fecha, indice));
CREATE TABLE enfen_estado (fecha TEXT PRIMARY KEY, estado TEXT, magnitud TEXT, texto TEXT, url TEXT);
CREATE TABLE exposicion (ubigeo TEXT, entidad TEXT, tipo_punto TEXT, cantidad INTEGER, fecha_corte TEXT,
                         PRIMARY KEY (ubigeo, entidad, tipo_punto));
CREATE INDEX idx_obs_fecha ON lluvia_obs (fecha);
CREATE INDEX idx_hechos ON hechos_fen (ubigeo, fecha);
```

**Volumen:** `lluvia_obs` crece unas 72 mil filas al año (196 × 365), lo que es despreciable. `hechos_fen` se purga a los 2 años, salvo lo vinculado a casos.

**Endpoints nuevos (GET con sesión):**
- `/api/fen/resumen`: franja superior.
- `/api/fen/mapa?capa=&fecha=`: GeoJSON liviano de una capa en una fecha, con caché de 10 min.
- `/api/fen/zona?ubigeo=`: panel lateral.
- `/api/fen/hechos?desde=`
- `/api/fen/exposicion` (POST, solo administradores): carga del CSV.

---

## 11. Ritmos, cupos y memoria

| Proceso | Ritmo | Llamadas aproximadas |
|---|---|---|
| Open-Meteo forecast, 196 puntos, con `past_days=3` | cada 1 h | 2 a 4 llamadas por hora, de hasta 100 coordenadas cada una |
| Open-Meteo archive, cierre del día | 1 vez al día | 2 a 4 |
| Open-Meteo flood, unos 20 ríos | cada 6 h | 1 |
| SENAMHI avisos y movimientos en masa (`GetFeatureInfo` o WFS) | cada 30 min y cada 3 h | hasta 196 por ciclo; espaciar 1 s; usar `EnEspera` |
| INDECI COEN (listado) | cada 15 min | 1 |
| ICEN, Niño 1+2, ENFEN | 1 vez al día, y ENFEN cada 6 h | 3 |
| X FEN | cada 30 min, o 10 min con casos graves | 1 a 3 búsquedas |

**Memoria:**
- No cargar los GeoJSON de distritos en Python: el servidor solo los sirve como estáticos.
- Los cálculos van por lotes y liberan memoria al terminar.
- Meta: **menos de 40 MB** extra en el contenedor.
- Cada fuente usa límite de tiempo por ruta y `EnEspera` entre turnos.

---

## 12. Fases de implementación (cada una se despliega por separado)

| Fase | Entrega | Cómo se acepta |
|---|---|---|
| **F0. Base geográfica** | Tabla `zonas`, nomenclátor con alias, GeoJSON simplificados en `static/geo/`, carga del CSV de exposición | Un texto como "huaico en Chosica" se ubica en Lima · Lima · Lurigancho; el mapa carga en menos de 2 s en celular |
| **F1. Proyección FEN** | ICEN, Niño 1+2 y ENFEN, con franja superior y resumen diario | La franja muestra los valores actuales con su fecha; resumen de prueba enviado solo al canal de prueba |
| **F2. Lluvia observada e histórico** | Climatología fuera de línea, `lluvia_obs`, indicadores, coropleta y línea de tiempo de 120 días | En el mapa se ven las anomalías de los últimos 7 días; el histórico se recorre día a día |
| **F3. Predicción** | Open-Meteo forecast y flood, avisos y movimientos en masa de SENAMHI (WMS en el mapa y consulta en los puntos) | Un aviso naranja vigente aparece en el mapa y en la tabla con sus provincias |
| **F4. Hechos** | Lectura del listado INDECI, filtro de noticias, X FEN con ubicación y certeza | Un reporte INDECI del día aparece como punto en su distrito con enlace al PDF |
| **F5. Motor de casos FEN** | `evaluar_fen`, estados, matriz, avisos con compuerta y recordatorios | Con datos simulados, un caso pasa de Aviso a Ocurriendo y a Confirmado, y avisa solo en cada cambio |
| **F6. Afectación operativa** | Cruce de exposición con quejas georreferenciadas, estado "Afectación operativa" y reporte de entidades expuestas por caso | Con exposición de prueba, un caso confirmado en una zona con agencias sube de nivel y lista las entidades |

---

## 13. Reglas para el implementador (obligatorias)

- **Commits:** hacer commits locales; `git push` y despliegue **solo cuando Adrián diga "sube"**, y hacer `git fetch` antes de subir.
- **Pruebas:** solo en copias aisladas (`DATA_DIR` en el scratchpad), con **todos** los canales de aviso reemplazados por simulaciones (`http_get` y ntfy). Borrar las copias al terminar.
- **Secretos:** nunca imprimirlos. Si una fuente pide clave (por ejemplo NASA Earthdata), Adrián la pega en `respaldos/<nombre>.env` y se pasa al servidor sin leerla.
- **Conexión al servidor:** `ssh -i ~/.ssh/monitor_azure adrian@136.114.162.86`, app en `/opt/monitor`. Todos los comandos con `timeout`.
  - **Al desplegar:** `docker compose up -d --build monitor` puede superar los 5 minutos. Si el límite de tiempo corta antes de recrear el contenedor, completar con `docker compose up -d monitor`.
- **Interfaz:**
  - estados estándar de la sección 2;
  - mensajes cortos en lenguaje simple, sin códigos HTTP;
  - fechas de renovación visibles en todo lo que tenga cupo;
  - nada se rotula como "cerrado" por fallar.
- **Lugar del proyecto:** `~/Library/CloudStorage/GoogleDrive-cabe990@gmail.com/Mi unidad/Trabajo/Proyectos/monitor-quejas-bancarias` (antes en ~/Desktop/Laboral).

---

## 14. Riesgos y límites conocidos

- **Lluvia de modelo:** ERA5 y los pronósticos suavizan las tormentas locales. Por eso los **Hechos** de INDECI, X y noticias tienen más peso que el modelo para confirmar.
- **Climatología de la costa:** casi nula, de ahí los pisos absolutos por región (sección 5.3).
- **ENFEN bloquea programas** con un 403: se necesita una vía alternativa o carga manual. Esto no debe frenar las fases.
- **Nombre de la capa WFS de avisos SENAMHI:** está por confirmar. El plan B es WMS `GetFeatureInfo`.
- **Términos de Open-Meteo, CARTO y OSM:** revisarlos para uso institucional. Si no aplican, contratar el plan comercial de Open-Meteo, que es barato, o autoalojarlo.
- **Ubicación desde texto:** puede equivocarse con nombres repetidos. Las publicaciones con ubicación dudosa se marcan y no escalan solas a Crítico.
- **Datos personales en X:** se guarda solo el texto, la URL, la fecha y el autor público, como ya se hace en el monitor.

---

## 15. Preguntas para Adrián (antes de F6)

1. ¿Existe un archivo interno con los **puntos de atención por distrito** de las entidades (oficinas, cajeros, agentes, centros de datos)? ¿Con qué frecuencia se actualiza?
2. ¿Qué **zonas priorizar**? Por defecto: Tumbes, Piura, Lambayeque, La Libertad, Áncash, Lima (cuencas del Rímac, Chillón y Lurín), Ica y Arequipa.
3. ¿Los avisos FEN van al **mismo canal del celular** o a uno aparte?
4. ¿Qué **umbrales** prefieres? Los de la sección 5.3 son una propuesta inicial.

---

## 16. Índice de riesgo operativo FEN por provincia (metodología implementada)

Es la vista por defecto del mapa. Combina amenaza, exposición y vulnerabilidad en un número de 0 a 100 por provincia.

**Riesgo = 100 × Amenaza × (0,4 + 0,6 × Exposición) × (0,8 + 0,4 × Vulnerabilidad)**

### Amenaza (0 a 1)

Cada componente tiene una intensidad *c* (0 a 1) y un peso *w* según su certeza. Se combinan como probabilidades independientes:

**A = 1 − Π(1 − w·c)**

| Componente | Etiqueta | w | Intensidad c |
|---|---|---|---|
| Lluvia observada fuera de lo normal | Hecho · modelo | 1,0 | Moderada 0,35 · Fuerte 0,6 · Extrema 0,85 |
| Hechos de las últimas 72 h | Hecho | 1,0 | Confirmado 0,8 (+0,05 por cada otro, tope 0,95) · Corroborado 0,6 · Reportado 0,45 · Rumor 0,15 |
| Aviso SENAMHI de hoy o mañana | Predicción | 0,85 | Amarillo 0,3 · Naranja 0,6 · Rojo 0,85, multiplicado por (0,5 + 0,5 × % de distritos cubiertos) |
| Peligro de huaicos a 24, 48 o 72 h | Predicción | 0,85 | Moderado 0,4 · Alto 0,7 · Muy alto 0,9, multiplicado por la cobertura y por un descuento por horizonte (1 / 0,9 / 0,8) |
| Caudal de río pronosticado (GloFAS) | Predicción · modelo | 0,8 | Sobre su P90 0,3 · P95 0,6 · P99 0,9 |
| Niño costero en curso | Proyección | 0,5 | Solo para la costa de Tumbes, Piura, Lambayeque, La Libertad y Áncash: ICEN extraordinario 0,6; ICEN fuerte o ENFEN en alerta 0,5 |

### Exposición (0 a 1)

- **Mientras no se cargue el archivo de la SBS:** rango percentil de la población provincial (INEI).
- **Con la exposición de la SBS:** 0,6 × rango de puntos de atención + 0,4 × rango de población.

### Vulnerabilidad (0 a 1)

- 0,5 × (1 − rango del IDH 2019) + 0,5 × rango de la pobreza total.
- Modula el riesgo en ±20 %.

### Clases

| Clase | Riesgo |
|---|---|
| Bajo | menos de 15 |
| Medio | 15 a 35 |
| Alto | 35 a 60 |
| Muy alto | 60 o más |

### Fuentes de exposición y vulnerabilidad

Base pública jmcastagnetto/ubigeo-peru-aumentado (MIT), con datos de INEI y PNUD, guardada en `static/geo/exposicion_base.json`.

### Cómo leerlo

- Sin amenaza activa, el riesgo es 0 aunque la provincia esté muy expuesta.
- La exposición nunca anula una amenaza: el factor mínimo es 0,4.
- El panel de cada provincia muestra el desglose por componente, cada uno con su etiqueta (Hecho, Predicción o Proyección).

## 17. Exposición de las entidades (fase F6, implementada)

### Carga del archivo de la SBS

- **Dónde:** pestaña FEN → "Exposición de las entidades", solo para administradores.
- **Formato:** CSV separado por coma o punto y coma, con plantilla descargable.
- **Columnas:**
  - **ubigeo** de 6 dígitos (se aceptan los que Excel recortó a 5), o en su lugar **departamento, provincia y distrito** como texto, que se buscan exactamente en esa jerarquía;
  - **entidad**;
  - **tipo_punto**;
  - **cantidad**;
  - **fecha_corte**, opcional.
- **Efecto:** cada carga reemplaza la anterior. El resultado indica las filas que no se pudieron ubicar.
- **Índice:** con el archivo cargado, la exposición pasa a ser 0,6 × rango de puntos de atención + 0,4 × rango de población. Una provincia que no figura en el archivo recibe 0 en la parte de puntos de atención.

### Quejas bancarias por zona

- Las quejas de las últimas 72 h que nombran un lugar del Perú se ubican con el nomenclátor.
- **Componente del índice:** si una provincia que ya tiene amenaza acumula 3 o más quejas, suma el componente "Quejas bancarias en la zona" (Hecho, peso 1):
  - 3 o más quejas: 0,3;
  - 5 o más quejas: 0,5;
  - 15 o más quejas: 0,7.
- **Estado del caso:** desde 0,5, el caso pasa a "Afectación operativa".

### Avisos y panel

- Los avisos de casos FEN incluyen las entidades expuestas en la provincia (las 5 con más puntos de atención).
- El panel de cada provincia las muestra junto con las quejas de la zona.

## 18. Quebradas críticas (implementado)

### Inventario

- **Archivo:** `static/geo/quebradas.json`, generado con `scripts/fen_quebradas.py`. Tiene **42 quebradas**:
  - **34 de OpenStreetMap**, con su trazo: Lima este, sur y norte, Trujillo, Talara, Tumbes, Piura-Sullana, Arequipa y Tacna. Se excluyen las de menos de 1,5 km y las que no tienen nombre propio.
  - **8 conocidas sin trazo en OpenStreetMap**, marcadas con "ubicación aproximada": Quirio, Carossio, Mariscal Castilla, Santo Domingo, La Ronda y Los Cóndores (Chosica y Chaclacayo), y Cansas y Tortolitas (Ica).
- **Datos de cada quebrada:**
  - **Desembocadura:** el extremo más bajo del cauce.
  - **Cabecera:** el extremo más alto según la altitud. En las aproximadas, es el punto más alto en un anillo de 3 a 8 km.
  - **Distrito:** el polígono que contiene la desembocadura.

### Cálculo cada 20 minutos

En la cabecera de cada quebrada se mide la lluvia horaria de Open-Meteo:

- observada: últimas 1, 3 y 24 h;
- pronosticada: próximas 3 y 6 h.

Las quebradas pueden estar en cuatro estados:

| Estado | Cuándo |
|---|---|
| **Activada** | Un hecho de las últimas 24 h de INDECI, noticias o X nombra la quebrada en su provincia |
| **Probable activación** | Lluvia observada en la cabecera sobre el umbral de activación, o pronóstico de 3 h sobre ese umbral |
| **Vigilancia** | Lluvia observada sobre el umbral de vigilancia, o pronóstico de 6 h sobre ese umbral |
| **Normal** | Ninguna de las anteriores |

**Umbrales en la cabecera (editables en `fen.umbrales_quebrada`):**

| Tipo de quebrada | Vigilancia | Probable activación |
|---|---|---|
| Costa árida (cabecera bajo 1500 m) | 4 mm en 3 h o 10 mm en 24 h | 8 mm en 3 h o 20 mm en 24 h |
| Andina | 8 mm en 3 h o 20 mm en 24 h | 15 mm en 3 h o 35 mm en 24 h |

### Uso en el índice y en el mapa

- **Componente "Quebradas" del índice de riesgo:**
  - Activada: 0,85, como Hecho;
  - Probable activación: 0,6, como Predicción · modelo, con peso 0,8;
  - Vigilancia: 0,3, como Predicción · modelo, con peso 0,8.
- **Mapa:** un triángulo en la desembocadura, con el color de su estado, y una línea punteada hasta la cabecera.

## 19. Avisos al celular: solo afectación operativa (ajuste del 06/12/2026)

Las primeras 34 horas en producción, del 05/12 a las 00:00 al 06/12 a las 13:35 UTC, el FEN generó 29 de los 53 avisos al celular (55 %). Ninguno era de afectación operativa. Todos marcaban peligro natural: casos que se abren por riesgo ≥ 60, el paso a Ocurriendo o a Confirmado, y la subida a Crítico. Además salían como Grave o Crítico, el mismo nivel que una caída de Interbank o Yape, de modo que los avisos operativos quedaban enterrados. Se corrigió así:

- **Celular.** Solo se avisa cuando un caso FEN entra en «Afectación operativa» (un hecho que afecta a entidades o un pico de quejas en la zona) y cuando se cierra un caso que llegó a ese estado. Es configurable con `fen.casos.avisar_estados`.
- **Nivel.** Grave o Crítico solo con afectación operativa (Crítico con riesgo ≥ 80). El peligro natural solo, sin afectación, queda en Medio (riesgo ≥ 60) o Leve. El nivel del caso sigue al estado actual y puede bajar.
- **Resumen diario de las 07:00.** Pasa a prioridad baja. Agrega «Cambios en 24 h»: casos nuevos, confirmados y cerrados, que se guardan en la tabla `fen_eventos`. Nada se pierde, solo deja de llegar suelto.
- **Lista de casos.** Por defecto muestra los «Casos operativos»: quejas, caídas, ciberseguridad y FEN con afectación. Los FEN de lluvia se ven con el filtro «FEN · lluvias», y la insignia de la pestaña cuenta solo los operativos.

## 20. Hechos que no son del FEN (ajuste del 06/12/2026)

El 06/12 se abrieron dos casos con «afectación operativa» en Ica y en Acobamba. Venían de publicaciones en X que pedían ayuda para animales («Yape/plin: 9…», PayPal). El texto mencionaba lluvia y la palabra «plin» contaba como afectación a entidades. Se corrigió así:

- **Hechos FEN.** Se descartan los pedidos de donación o ayuda con un número de billetera o PayPal (`COLECTA_FEN`) y lo que el monitor ya trata como ruido (`RUIDO`).
- **`AFECTA_RE`.** Exige un canal de una entidad financiera: agencia, cajero, agente bancario, sucursal, oficina del banco o «sin sistema». Ya no bastan palabras sueltas como «cerrado», «sin luz», «yape» o «plin».
- **Entidades afectadas.** No cuentan Yape, Plin, la SBS ni el BCRP.
- **Afectación operativa.**
  - No se declara con un hecho de certeza «Rumor».
  - Solo abre un caso si el riesgo de la provincia es ≥ 35.
  - Si deja de sostenerse, el caso baja de estado sin avisar.

## 21. Al celular, solo los eventos críticos en capitales de región (ajuste del 12/12/2026)

Al celular solo llega un evento que **ya ocurrió**: lluvia torrencial, huaico o inundación en una **capital de región**. Se cuenta como capital la provincia capital del departamento (código DD01) y además Huaura, por Huacho.

**Evidencia mínima en 24 h:**
- un reporte de INDECI cuyo distrito pertenece a esa provincia;
- dos notas de prensa distintas que solo nombran lugares de esa provincia;
- una nota de prensa más lluvia medida Fuerte o Extrema en la provincia. Esta vía no vale para un huaico.

**Qué no cuenta:**
- las publicaciones de X por sí solas;
- los textos de pronóstico, riesgo, guía o prevención.

**Envío:**
- un aviso por ciudad cada 24 h, con todos sus peligros;
- el nivel es Crítico si hay un reporte de INDECI y la lluvia medida es Extrema; si no, Grave.

**Resumen diario:** solo sale si hubo algún evento de este tipo.

**Casos FEN por provincia:** siguen en el mapa y en la lista de casos. Solo la afectación operativa en una capital va al celular.
