# Módulo de inteligencia de ciberseguridad (prospectiva y prevención)

Diseño: 16/12/2026. Estado: **diseño aprobado para implementar por fases**. Lo implementa un modelo de menor costo siguiendo este documento al pie de la letra (§12).

## 1. Para qué

El módulo actual de ciberseguridad detecta **incidentes materializados** contra entidades peruanas (hackeos, filtraciones, phishing, infostealers). Llega cuando el daño ya ocurrió.

El nuevo módulo vigila **lo que todavía no ha llegado al Perú, o está llegando**:

- herramientas ofensivas nuevas (p. ej. **ARTEX**: un framework de pruebas de seguridad que, según lo reportado en noviembre de 2026, se usa con modelos de lenguaje para automatizar intrusiones; alerta del FBI; 200+ organizaciones en 14 países, incluidas financieras);
- vulnerabilidades que ya se están explotando en tecnología que usan los bancos;
- campañas y actores que atacan al sector financiero (ransomware, troyanos bancarios, fraude);
- incidentes en bancos de **países vecinos** y de **países de referencia** (Europa, EE.UU.) de los que se puede aprender;
- alertas y guías de autoridades (FBI, CISA, ENISA, BCE, CERT nacionales).

Entrega: **un aviso diario a las 08:00 (Lima) con las novedades, solo si las hay**, más una pestaña "Inteligencia" en el panel.

Pregunta que debe responder cada aviso: *¿hay algo nuevo, en el mundo o en la región, que pueda afectar la seguridad de la información de los bancos peruanos, y qué debería revisarse?*

## 2. Qué entra y qué no

| Tipo (campo `tipo`) | Ejemplo | Entra si |
|---|---|---|
| `herramienta` | ARTEX, kits de phishing como servicio, nuevos infostealers | Es nueva o tiene un cambio relevante (uso en ataques reales, filtración del código, nueva versión) |
| `vulnerabilidad` | CVE en Fortinet/Citrix/Ivanti explotado activamente | Está en el catálogo KEV de CISA, o tiene explotación pública **y** afecta a un producto del inventario (§6) |
| `campana` | Grupo de ransomware contra bancos de la región; troyano bancario (Grandoreiro, Mispadu, Mekotio…) | Apunta al sector financiero o a Latinoamérica |
| `incidente_referencia` | Banco chileno o colombiano atacado; banco europeo con ransomware | Víctima del sector financiero en un país vigilado (§3) |
| `aviso_autoridad` | PSA del FBI/IC3, aviso de CISA, guía de ENISA/BCE/EBA, alerta de CSIRT Chile | Trata de amenazas, no de trámites ni de eventos |
| `exposicion_peru` | Ya existe (infostealers, dominios que imitan, ransomware.live PE) | Se **reutiliza**; el resumen diario la incluye como sección |

No entra: noticias de producto o marketing de proveedores, eventos/congresos, opinión, regulación sin componente de amenaza, incidentes fuera del sector financiero en países lejanos (salvo que la técnica sea nueva y trasladable).

## 3. Cobertura geográfica (prioridad)

1. **Perú** (todo lo que el módulo actual no capture como incidente).
2. **Vecinos y región:** Chile, Colombia, Ecuador, Bolivia, Brasil, Argentina, México. Sirven de alerta temprana: los mismos grupos y troyanos bancarios suelen atacar en ola.
3. **Referencia:** EE.UU., Unión Europea (en especial España, Alemania, Francia, Países Bajos, Italia), Reino Unido.
4. **Resto del mundo:** solo si es herramienta o vulnerabilidad nueva aplicable a cualquier banco.

## 4. Fuentes (inventario exhaustivo)

Todas son gratuitas. Cada URL **se verifica en la fase 1** (§12): la que no responda o no tenga RSS se cambia por lectura de la página o se descarta y se anota en §13. Formato de config: `CONFIG["inteligencia"]["fuentes"]` = lista de `{id, nombre, url, formato (rss|json|html|api), nivel (1-4), region, idioma, cada_min}`.

**Nivel** = confianza: 1 autoridad oficial, 2 casa de investigación con análisis propio, 3 prensa especializada, 4 agregadores, cuentas o rastreadores (requiere corroboración).

### 4.1 Autoridades y CERT — nivel 1

**EE.UU.**
- CISA – avisos y alertas: `https://www.cisa.gov/cybersecurity-advisories/all.xml`
- CISA – catálogo KEV (vulnerabilidades explotadas): `https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json`
- CISA – noticias: `https://www.cisa.gov/news.xml`
- FBI IC3 – anuncios de servicio público (PSA): `https://www.ic3.gov/PSA` (HTML; buscar RSS)
- NSA Cybersecurity – avisos: `https://www.nsa.gov/Press-Room/Cybersecurity-Advisories-Guidance/` (HTML)
- Tesoro/FinCEN – alertas al sector financiero: `https://www.fincen.gov/news-room` (HTML; filtrar "cyber", "ransomware", "fraud")
- FS-ISAC – noticias públicas: `https://www.fsisac.com/newsroom` (HTML)

**Europa**
- ENISA – noticias y panorama de amenazas: `https://www.enisa.europa.eu/news` (buscar RSS)
- CERT-EU – publicaciones de inteligencia: `https://cert.europa.eu/publications/threat-intelligence` (buscar RSS)
- Europol – noticias (operaciones contra cibercrimen, IOCTA): `https://www.europol.europa.eu/newsroom`
- BCE / Supervisión Bancaria – ciberresiliencia: `https://www.bankingsupervision.europa.eu/press/html/index.en.html` (filtrar "cyber")
- EBA – DORA y ciberriesgo: `https://www.eba.europa.eu/publications-and-media/press-releases` (filtrar)
- **España:** INCIBE-CERT avisos `https://www.incibe.es/incibe-cert/alerta-temprana/avisos` (RSS en la página); CCN-CERT `https://www.ccn-cert.cni.es/`
- **Francia:** CERT-FR alertas `https://www.cert.ssi.gouv.fr/alerte/feed/`, avisos `https://www.cert.ssi.gouv.fr/avis/feed/`, CTI `https://www.cert.ssi.gouv.fr/cti/feed/`
- **Alemania:** BSI `https://www.bsi.bund.de/SiteGlobals/Functions/RSSFeed/RSSNewsfeed/RSSNewsfeed.xml`
- **Reino Unido:** NCSC `https://www.ncsc.gov.uk/api/1/services/v1/report-rss-feed.xml` y `.../news-rss-feed.xml`
- **Países Bajos:** NCSC-NL `https://advisories.ncsc.nl/rss/advisories`

**Latinoamérica**
- Perú – PeCERT (Secretaría de Gobierno Digital): `https://www.gob.pe/pecert` (alertas en gob.pe; HTML)
- Chile – CSIRT de Gobierno: `https://www.csirt.gob.cl/alertas/` (y `/vulnerabilidades/`); CMF Chile comunicados de incidentes
- Colombia – ColCERT: `https://www.colcert.gov.co/`; CSIRT Financiero (Asobancaria) si publica
- Brasil – CERT.br `https://www.cert.br/`; CTIR Gov `https://www.gov.br/ctir/`; Banco Central do Brasil (comunicados de incidentes con datos Pix)
- México – CERT-MX (Guardia Nacional) y CONDUSEF alertas de fraude
- Argentina – CERT.ar / BA-CSIRT; Ecuador – EcuCERT (ARCOTEL); Uruguay – CERTuy; Bolivia – CGII

**Internacional financiero (baja frecuencia, alto valor):** FSB, BIS (Comité de Basilea / CPMI), FMI (notas de ciberriesgo), SWIFT (avisos públicos de fraude en pagos).

### 4.2 Investigación de amenazas — nivel 2 (RSS)

- Microsoft Threat Intelligence: `https://www.microsoft.com/en-us/security/blog/topic/threat-intelligence/feed/`
- Google Threat Intelligence / Mandiant: `https://cloud.google.com/blog/topics/threat-intelligence` (buscar RSS)
- Palo Alto Unit 42: `https://unit42.paloaltonetworks.com/feed/`
- Cisco Talos: `https://blog.talosintelligence.com/rss/`
- Kaspersky Securelist: `https://securelist.com/feed/` (fuerte en troyanos bancarios latinoamericanos)
- **ESET WeLiveSecurity (español):** `https://www.welivesecurity.com/es/rss/feed/` (muy fuerte en Latinoamérica)
- Check Point Research: `https://research.checkpoint.com/feed/`
- SentinelOne Labs: `https://www.sentinelone.com/labs/feed/`
- CrowdStrike: `https://www.crowdstrike.com/en-us/blog/feed/`
- Proofpoint Threat Insight: `https://www.proofpoint.com/us/threat-insight` (buscar RSS)
- Trend Micro Research: `https://www.trendmicro.com/en_us/research.html` (buscar RSS)
- Sophos X-Ops: `https://news.sophos.com/en-us/category/threat-research/feed/`
- IBM X-Force: `https://www.ibm.com/think/x-force` (HTML)
- Group-IB: `https://www.group-ib.com/blog/` (buscar RSS; fuerte en fraude bancario)
- Recorded Future / Insikt: `https://www.recordedfuture.com/research` (buscar RSS)
- Metabase Q / Ocelot (Latinoamérica): `https://www.metabaseq.com/` (HTML)
- Kaspersky/ESET en portugués para Brasil (troyanos que luego llegan a Perú)

### 4.3 Prensa especializada — nivel 3 (RSS)

- The Record (Recorded Future News): `https://therecord.media/feed`
- BleepingComputer: `https://www.bleepingcomputer.com/feed/`
- The Hacker News: `https://feeds.feedburner.com/TheHackersNews`
- SecurityWeek: `https://www.securityweek.com/feed/`
- Dark Reading: `https://www.darkreading.com/rss.xml`
- KrebsOnSecurity: `https://krebsonsecurity.com/feed/`
- CyberScoop: `https://cyberscoop.com/feed/`
- Help Net Security: `https://www.helpnetsecurity.com/feed/`
- **Español:** Una al Día (Hispasec) `https://unaaldia.hispasec.com/feed/`; Segu-Info (Argentina) `https://blog.segu-info.com.ar/feeds/posts/default`; DPL News ciberseguridad; CSO España
- **Portugués:** CISO Advisor `https://www.cisoadvisor.com.br/feed/`; Tecmundo Segurança

### 4.4 Vulnerabilidades — nivel 1–2 (API)

- CISA KEV (arriba): **fuente principal**; todo KEV nuevo es candidato.
- NVD API 2.0: `https://services.nvd.nist.gov/rest/json/cves/2.0?lastModStartDate=…` – solo CVSS ≥ 9 y producto del inventario.
- EPSS (FIRST): `https://api.first.org/data/v1/epss?cve=…` – probabilidad de explotación; prioriza.
- GitHub Security Advisories: `https://api.github.com/advisories` (opcional).
- PSIRT de fabricantes del inventario (RSS): Fortinet `https://www.fortiguard.com/rss/ir.xml`, Cisco `https://sec.cloudapps.cisco.com/security/center/psirtrss20/CiscoSecurityAdvisory.xml`, Palo Alto `https://security.paloaltonetworks.com/rss.xml`, Microsoft MSRC (API de actualizaciones mensuales), Citrix, Ivanti, F5, VMware/Broadcom, Oracle (CPU trimestral), SAP (patch day).

### 4.5 Ransomware y filtraciones — nivel 4 (rastreadores)

- ransomware.live (ya se usa para PE): extender a `CL, CO, EC, BO, BR, AR, MX, ES, US` y filtrar sector financiero/seguros. API v2 `countryvictims/<país>`; revisar si existe filtro por sector.
- RansomLook: `https://www.ransomlook.io/api/` (grupos y publicaciones recientes).
- Lista de grupos y fuentes de la "dark web" mantenida por la comunidad (p. ej. repositorio deepdarkCTI en GitHub) – **solo como inventario de nombres de grupos**, no se visitan sitios .onion.

### 4.6 Indicadores técnicos — nivel 4 (ya existen o se amplían)

- abuse.ch ThreatFox y URLhaus (ya se usan para Perú): añadir familias bancarias latinoamericanas como etiqueta de vigilancia.
- abuse.ch Feodo Tracker (botnets bancarias): `https://feodotracker.abuse.ch/downloads/ipblocklist.json`.
- AlienVault OTX (requiere clave gratuita): pulsos con etiquetas `banking`, `latam`, `peru`.
- MalwareBazaar (requiere Auth-Key gratuita): muestras recientes por familia bancaria.

Los indicadores **no** se envían en el aviso diario; se muestran en el panel y se exportan (CSV) para el equipo técnico.

### 4.7 Cuentas en X (vía RSSHub, ya disponible) — nivel 4

Se reutiliza el mecanismo de referentes, en un grupo nuevo `inteligencia`. Candidatas (verificar que existan y publiquen): cuentas de rastreo de ransomware y filtraciones de alcance mundial, investigadores latinoamericanos de ESET/Kaspersky, cuentas oficiales de CISA, FBI, INCIBE, CSIRT Chile, ColCERT. Solo cuentan si otra fuente de nivel 1–3 lo corrobora o si la cuenta es oficial.

### 4.8 Búsquedas en Google News (ya existe `_rss_items`)

Consultas diarias en es/en/pt, con `when:2d`:
- `FBI OR CISA alerta herramienta ciberataque bancos`, `"AI" offensive framework banks attack`
- `ciberataque banco (Chile OR Colombia OR Ecuador OR Bolivia OR Brasil OR Argentina OR México)`
- `troyano bancario América Latina`, `ransomware banco Europa`, `ataque banco ransomware Estados Unidos`
- Una consulta por cada **tema vigilado** (§5.4), p. ej. `ARTEX ciberataque`.

## 5. Funcionamiento

### 5.1 Lectura

`trabajador_inteligencia()` (hilo nuevo, como `trabajador_referentes`): recorre las fuentes según `cada_min` (nivel 1: 60 min; KEV: 6 h; blogs y prensa: 2 h; Google News: 4 h; X: 3 h), con `http_get`, tiempo límite 30 s y límite de tamaño. Reusa `_rss_items` para RSS/Atom.

Cada fuente actualiza `ESTADO["intel_fuentes"][id] = {ok, revisado, nuevos, error}` y entra en `vigilar_fuentes()` con umbral de 24 h (una fuente oficial caída por más de un día genera "Fuente caída", sin correo).

### 5.2 Almacenamiento

Tabla `intel_items`:
`id` (sha1 de la URL normalizada), `fuente`, `nivel`, `url`, `titulo`, `texto` (máx. 4000 caracteres), `fecha`, `capturado`, `idioma`, `region` (pe|vecino|referencia|global), `tipo` (§2), `sector_fin` (0/1), `cves` (json), `actores` (json), `herramientas` (json), `tecnicas` (json: IDs ATT&CK validados, §5.6), `paises` (json), `puntaje` (0–100), `tema` (id del tema), `resumen_ia`, `valoracion` (relevante|irrelevante|null), `valorado_por`, `incluido_resumen` (fecha).

Tabla `intel_temas` (agrupa varias publicaciones sobre lo mismo):
`id`, `titulo`, `tipo`, `primera`, `ultima`, `n_fuentes`, `nivel_max` (el mejor nivel de fuente), `estado` (nuevo|en_desarrollo|estable|archivado), `vigilado` (0/1), `palabras` (json: alias para búsqueda, p. ej. ["artex"]), `resumen`, `que_hacer`, `notas`.

Retención: ítems 180 días; temas vigilados sin límite.

### 5.3 Clasificación y puntaje (sin IA primero, IA después)

1. **Descartes por reglas:** marketing ("webinar", "descarga nuestro informe", "evento"), duplicados exactos.
2. **Extracción por reglas:** CVE (`CVE-\d{4}-\d{4,}`), países (lista y banderas), sector financiero (bank|banco|banca|fintech|payment|pagos|Pix|SWIFT|ATM|cajero|seguros|insurance|AFP|pension fund), actores y herramientas conocidos (lista en config, alimentada por el analista y por la IA).
3. **Puntaje base:**
   - nivel de fuente: 1 → +30, 2 → +20, 3 → +10, 4 → +0
   - sector financiero → +25
   - región: pe +25, vecino +20, referencia +10
   - KEV o explotación activa → +20; producto del inventario → +20
   - tema vigilado → +15; mencionado por ≥ 3 fuentes en 48 h → +15
   - aviso de autoridad sobre amenaza → +15
4. **IA** (solo ítems con puntaje base ≥ 40, máx. 60 por día): `_ia_post` con el mismo patrón de proveedores y modelos que `_ia_ciberincidente`. Pide JSON: `{relevante: bool, tipo, resumen_es (máx. 60 palabras), por_que_importa (máx. 40), que_revisar: [máx. 3 acciones preventivas genéricas], tema_sugerido, actores, herramientas, tecnicas_attack: [IDs]}`. Las técnicas se validan contra el catálogo (§5.6). Ejemplos tomados de las valoraciones del analista (§7). Si no hay IA: el ítem queda con el puntaje base y un resumen que es el primer párrafo.
5. **Agrupar en temas:** mismo CVE → mismo tema; mismo nombre de herramienta o actor → mismo tema; si no, similitud de título ≥ 0,5 (función `_similar` ya existe) en 7 días.

Umbral para el resumen diario: tema con puntaje ≥ 60, o tema vigilado con novedades.

### 5.4 Temas vigilados (prospectiva)

Lista que el analista mantiene (panel, botón "Vigilar este tema"). Se siembra con **ARTEX**. Para cada tema vigilado:
- se añade su consulta a Google News y a X;
- cualquier publicación nueva sube el tema al resumen ("ARTEX: nuevo aviso de CISA; ahora con 23 países afectados");
- la ficha del tema muestra la línea de tiempo, fuentes, indicadores y "qué revisar".

### 5.5 Enlace con incidentes

Cuando el módulo de incidentes abre un caso de ciberseguridad en Perú, se buscan temas de los últimos 90 días con la misma herramienta, actor, CVE o técnica. Si hay coincidencia, la ficha del caso muestra "Posible relación: tema ARTEX" (sin afirmarlo en el aviso).

### 5.6 MITRE ATT&CK (clasificación de técnicas)

ATT&CK no es fuente de novedades: es el vocabulario común para clasificarlas.

- **Catálogo:** `enterprise-attack.json` (STIX 2.1) del repositorio oficial `mitre-attack/attack-stix-data` en GitHub; también `mobile-attack.json` (troyanos bancarios en Android). Se descarga al arrancar si no existe y se renueva cada 30 días; se guarda en `/data/attack/`. Se extraen a una tabla `attack_catalogo`: `id` (p. ej. T1190, T1078.004), `nombre`, `tactica(s)`, `tipo` (tecnica|grupo|software|mitigacion), `alias` (json), `mitigaciones` (json de M-IDs), `url`.
- **Asignación:** (1) por reglas, si el texto cita un ID (`T\d{4}(\.\d{3})?`); (2) por la IA (§5.3 paso 4), máximo 5 técnicas por ítem. **Solo se guardan IDs que existen en el catálogo**; los demás se descartan. Un tema acumula las técnicas de sus ítems.
- **Alias de actores y herramientas:** los `alias` de grupos y software del catálogo alimentan la extracción de actores/herramientas (§5.3 paso 2) y la agrupación en temas (§5.3 paso 5): publicaciones que usan nombres distintos del mismo grupo caen en el mismo tema.
- **"Qué revisar":** a cada técnica se le adjuntan sus mitigaciones del catálogo (nombre en español traducido por la IA una sola vez y guardado). La IA las usa para redactar las acciones preventivas del tema.
- **Incidentes del Perú:** el módulo actual también asigna técnicas a los casos de ciberseguridad (misma función), para comparar lo local con lo internacional y para el enlace del §5.5 (coincidencia de técnicas como criterio adicional).
- **Limitaciones:** la asignación por IA es aproximada (indicativa, para tendencias). ATT&CK cubre intrusiones a la entidad, no fraude a clientes (estafas, suplantación, robo de cuentas): ese tipo de amenaza se sigue clasificando con las categorías propias del monitor.
- **Panel:** en la pestaña Inteligencia, cuadro "Técnicas más vistas (30 días)" por táctica, con variación frente a los 30 días previos y separación región/mundo; en cada tema, chips con las técnicas (enlace a attack.mitre.org).
- **Aviso diario:** no lista técnicas (ruido); solo si una técnica sube con fuerza en la región se incluye una línea: «En aumento en la región: robo de credenciales en la nube (T1078.004), 7 temas en 30 días».

## 6. Inventario tecnológico (para priorizar vulnerabilidades)

`CONFIG["inteligencia"]["inventario"]`: lista de fabricantes/productos frecuentes en la banca peruana, **genérica y no confidencial** (no por entidad). Semilla: Fortinet FortiOS/FortiGate, Palo Alto PAN-OS, Cisco ASA/FTD/IOS XE, Citrix NetScaler, Ivanti Connect Secure, F5 BIG-IP, Microsoft Exchange/SharePoint/Windows Server/Entra ID, VMware ESXi/vCenter, Oracle WebLogic/Database, IBM (MQ, WebSphere, AIX), SAP, Atlassian Confluence/Jira, MOVEit/GoAnywhere (transferencia de archivos), Veeam, SonicWall, Check Point, Apache Tomcat/Struts, Java/Log4j, Kubernetes. El analista puede editarla en el panel (pestaña Sistema).

## 7. Retroalimentación

Igual que en alertas de ciberseguridad: en cada tema, botones **✓ Útil** / **✗ No relevante**; en el resumen diario, la valoración del aviso (`valorar_notificacion`, ya existe) se propaga a los temas incluidos. Las últimas 5 + 5 valoraciones son los ejemplos de la IA; un tema similar (≥ 0,5) a uno marcado "no relevante" pierde 30 puntos.

## 8. Aviso diario

- **Hora:** 08:00 Lima (fin del horario nocturno). Marca `intel_resumen|AAAA-MM-DD`; no se repite. Solo se guarda la marca si se entregó (como el resto).
- **Solo si hay novedades** (≥ 1 tema sobre el umbral). Si no hay, no se envía nada.
- **Canal:** ntfy, `tipo="Inteligencia"`, nivel = el mayor de los temas, sin correo (excluir en `_va_a_correo`).
- **Formato** (máx. ~1500 caracteres; el detalle está en el panel):

```
Inteligencia ciber · 17/12 · 3 novedades
🔴 ARTEX (herramienta IA de intrusión) — CISA publica indicadores; usada contra bancos en Brasil y México. Revisar: accesos VPN expuestos, credenciales cloud.
🟠 CVE-2026-XXXX Fortinet FortiOS — explotada activamente (KEV). Revisar: parche y exposición a internet.
🟡 Chile: troyano bancario «X» en campaña contra clientes de banca móvil. Revisar: alertas a clientes.
Exposición Perú (24 h): 2 dominios que imitan, 0 víctimas de ransomware.
Más: https://…/#inteligencia
```

- **Aviso inmediato** (excepción, fuera del resumen): solo si (a) KEV nuevo de un producto del inventario con explotación por ransomware, o (b) aviso de autoridad nivel 1 que nombre al sector financiero de Perú o Latinoamérica. Configurable `inmediato: true|false`; por defecto `true`. Respeta el horario nocturno (nivel ≥ Grave).

## 9. Panel

Pestaña nueva **"Inteligencia"** (junto a Ciberseguridad):
- Arriba: temas de los últimos 7 días ordenados por puntaje, con chips de tipo y región, número de fuentes, "vigilado".
- Ficha del tema: resumen, por qué importa, qué revisar, línea de tiempo de publicaciones (fuente, nivel, fecha, enlace), indicadores exportables, notas del analista, botones de valoración y "Vigilar".
- Filtros: tipo, región, nivel mínimo de fuente, solo vigilados.
- Estado de fuentes (en Sistema): última lectura y errores de cada fuente.

## 10. Confidencialidad

- Las notificaciones que las entidades supervisadas envían a la SBS (como la del banco que reportó ARTEX) **no se cargan en el monitor** ni se envían a la IA (los proveedores de IA son externos).
- El analista puede anotar en un tema, en `notas`, una marca genérica ("reportado por entidad supervisada") sin nombres. Las `notas` **nunca** se incluyen en el prompt de la IA ni en el aviso.

## 11. Costo y carga

- ~70 fuentes; ~400–800 ítems nuevos por día; texto truncado a 4000 caracteres: < 5 MB/día en SQLite.
- IA: ≤ 60 llamadas por día, con proveedores gratuitos ya configurados.
- Red: lecturas escalonadas (desfase inicial aleatorio por fuente) para no saturar la VM.

## 12. Plan de implementación (para el modelo que ejecute)

Reglas para quien implemente:
- Todo en `server.py` e `index.html`, siguiendo el estilo existente (funciones con docstring en español, `with _db_lock, db() as con`, `http_get`, `ESTADO`, `enviar_notificacion`).
- Probar **solo en copia aislada**, en la VM (`ssh -i ~/.ssh/monitor_azure adrian@136.114.162.86`, siempre con `timeout`): `D=$(mktemp -d)`; `docker cp monitor-monitor-1:/app $D/t`; copiar encima el `server.py` nuevo y el script de prueba; respaldar la base con `sqlite3.backup` dentro del contenedor a `/tmp/copia.db` y `docker cp` a `$D/quejas.db`, más `/data/config.json`; ejecutar `docker run --rm -e DATA_DIR=/d -e NOTIFY_NTFY_TOPIC= -v $D:/d -v $D/t:/t -w /t --entrypoint python3 <imagen del contenedor> /t/prueba.py` (añadir `--env-file /opt/monitor/monitor.env` solo si la prueba necesita IA). El script importa `server.py` con importlib y reemplaza `enviar_notificacion` y `_hay_canal_aviso`. Borrar `$D` al terminar.
- Hacer commit local por fase. **No hacer push ni desplegar sin un "sube" explícito de Adrián.**
- No escribir secretos en el repositorio; las claves (OTX, MalwareBazaar) van en `/opt/monitor/monitor.env` y las ingresa Adrián.

**Fase 1 — Fuentes (1 commit).**
1. Script de verificación que lee cada URL de §4 y reporta: código HTTP, formato detectado, nº de ítems, fecha del más reciente. Ejecutar desde la VM (red del servidor).
2. Corregir URLs, buscar el RSS real de las marcadas "buscar RSS", descartar las que no sirvan. Registrar el resultado en §13 de este documento.
3. Guardar la lista final en `CONFIG_DEFECTO["inteligencia"]["fuentes"]`.

**Fase 2 — Lectura y almacenamiento (1 commit).** `_tabla_intel(con)`, lectores `intel_leer_rss`, `intel_leer_kev`, `intel_leer_ransomware`, `intel_leer_google`, `trabajador_inteligencia`, integración con `vigilar_fuentes`. Prueba: 24 h simuladas en copia → conteo por fuente sin errores.

**Fase 3 — Clasificación, puntaje, temas (1 commit).** Reglas §5.3 pasos 1–3 y 5; temas §5.2; tema vigilado ARTEX sembrado. Prueba: con los ítems de la fase 2, listar los 20 temas de mayor puntaje y revisar a mano que no haya marketing ni duplicados.

**Fase 4 — IA, ATT&CK y retroalimentación (1 commit).** §5.3 paso 4, §5.6 y §7. Prueba adicional: todas las técnicas guardadas existen en el catálogo; ARTEX recibe técnicas coherentes (acceso inicial / credenciales). Prueba: 30 ítems; comparar con juicio manual; ≥ 80 % de acuerdo.

**Fase 5 — Aviso diario e inmediato (1 commit).** §8. Prueba: generar el texto del resumen con datos de la copia y mostrarlo a Adrián antes de activar.

**Fase 6 — Panel (1 commit).** §9 y enlace con casos §5.5.

**Criterios de aceptación finales:**
- Si se hubiera ejecutado en noviembre de 2026, ARTEX aparece en el resumen del día de la alerta del FBI (o del día siguiente).
- Un día sin novedades sobre el umbral no genera aviso.
- Ningún aviso supera ~1500 caracteres; ningún aviso de inteligencia va por correo.
- Ninguna fuente caída detiene el resto.

## 13. Registro de verificación de fuentes

(Lo completa la fase 1: fuente · estado · URL final · observaciones.)

## 14. Decisiones pendientes de Adrián

1. Aviso inmediato (§8): ¿activado por defecto?
2. Claves gratuitas de AlienVault OTX y MalwareBazaar: ¿se crean? (Las crea e ingresa Adrián.)
3. Inventario tecnológico (§6): ¿se ajusta la semilla?
