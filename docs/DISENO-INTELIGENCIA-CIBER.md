# Módulo de inteligencia de ciberseguridad (prospectiva y prevención)

Diseño: 16/12/2026 · revisión 2 (16/12/2026: restricciones del servidor, confianza, supervisores pares, fuentes nuevas, control de ruido). Estado: **diseño aprobado para implementar por fases**. Lo implementa un modelo de menor costo siguiendo este documento al pie de la letra (§12).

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

**Supervisores pares (alto valor para la SBS: qué les piden otros supervisores a sus bancos).** Tipo `aviso_autoridad`, subtipo `supervisor`:
- EE.UU.: NYDFS (cartas a la industria sobre ciberriesgo, p. ej. amenazas con IA) `https://www.dfs.ny.gov/industry_guidance/industry_letters`; OCC boletines; FFIEC (ciberseguridad); Reserva Federal (SR letters).
- Europa: BCE/MUS (arriba), Banco de España, BaFin, Banque de France/ACPR, Bank of England/PRA (CBEST), DNB.
- Asia-Pacífico (referencia de buenas prácticas): MAS Singapur (avisos de ciberseguridad), HKMA.
- Latinoamérica: CMF Chile (incidentes operacionales reportados y normas), Superintendencia Financiera de Colombia (circulares), Banco Central do Brasil (incidentes de seguridad Pix), CNBV México, BCRA, Superintendencia de Bancos de Ecuador y ASFI Bolivia.
- Regionales: ASBA (Asociación de Supervisores Bancarios de las Américas), CEMLA, OEA/CICTE (programa de ciberseguridad), BID (informes de ciberseguridad regional).
- Seguros y pensiones (la SBS también los supervisa): IAIS (temas de ciberriesgo), IOPS.

**Perú (además de PeCERT):** Centro Nacional de Seguridad Digital (gob.pe, alertas), Policía Nacional – DIVINDAT (alertas de fraude), ASBANC (comunicados), Indecopi solo si emite alertas de fraude.

**Otras autoridades de referencia (nivel 1):** Canadá CCCS (avisos, RSS), Australia ASD/ACSC (alertas, RSS), Japón JPCERT/CC, Singapur CSA.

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
- **Malware móvil bancario (muy relevante para Yape, Plin y banca móvil):** ThreatFabric `https://www.threatfabric.com/blogs`, Cleafy Labs, Zimperium zLabs, Lookout.
- **Explotación de equipos de borde (VPN, firewalls):** Rapid7 (Emerging Threat Reports), watchTowr Labs, Huntress, Arctic Wolf.
- **Intrusiones con detalle de técnicas (alimenta ATT&CK):** The DFIR Report `https://thedfirreport.com/feed/`.
- **Latinoamérica:** Axur (Brasil, fraude y marca), Lumu (Colombia), Scitum (México), Kaspersky Latam (español), Fortinet/FortiGuard Labs (panorama de amenazas por país).
- **Fraude y phishing:** Netcraft, Zscaler ThreatLabz, Group-IB (arriba).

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
- **ENISA EUVD** (base europea de vulnerabilidades, con marca de explotadas): API pública; complementa a NVD.
- **Lista CVE oficial** (repositorio `CVEProject/cvelistV5`, archivos delta): respaldo cuando NVD se atrasa en enriquecer CVE (pasó en 2024–2025).
- VulnCheck KEV (comunitario, clave gratuita; más amplio y temprano que el de CISA) – opcional.
- GreyNoise (etiquetas de escaneo masivo en aumento; API comunitaria limitada) – opcional: anticipa explotación antes del KEV.
- Shadowserver (panel público por país: equipos vulnerables expuestos en Perú por CVE) – opcional; permite decir «hay N equipos de ese producto vulnerables expuestos en Perú».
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

- **Exposición del Perú (amplía lo existente):** Have I Been Pwned – últimas filtraciones públicas (`https://haveibeenpwned.com/api/v3/breaches`, sin clave) filtradas por dominio `.pe` o nombre de entidad; OpenPhish feed comunitario (`https://openphish.com/feed.txt`) y PhishTank (clave gratuita) filtrados por marcas de entidades peruanas (reusar `marca_imitada`).

Los indicadores **no** se envían en el aviso diario; se muestran en el panel y se exportan (CSV) para el equipo técnico.

### 4.7 Cuentas en X (vía RSSHub, ya disponible) — nivel 4

Se reutiliza el mecanismo de referentes, en un grupo nuevo `inteligencia`. Candidatas (verificar que existan y publiquen): cuentas de rastreo de ransomware y filtraciones de alcance mundial, investigadores latinoamericanos de ESET/Kaspersky, cuentas oficiales de CISA, FBI, INCIBE, CSIRT Chile, ColCERT. Solo cuentan si otra fuente de nivel 1–3 lo corrobora o si la cuenta es oficial.

### 4.7 bis Mastodon (infosec.exchange) — nivel 4

Muchos investigadores dejaron X. Mastodon da RSS sin clave: por cuenta (`https://infosec.exchange/@usuario.rss`) y por etiqueta (`https://infosec.exchange/tags/ransomware.rss`, `/tags/threatintel.rss`, `/tags/banking.rss`). Mismo tratamiento que X: corroboración obligatoria.

### 4.8 Búsquedas en Google News (ya existe `_google_news`)

Consultas diarias en es/en/pt, con `when:2d`:
- `FBI OR CISA alerta herramienta ciberataque bancos`, `"AI" offensive framework banks attack`
- `ciberataque banco (Chile OR Colombia OR Ecuador OR Bolivia OR Brasil OR Argentina OR México)`
- `troyano bancario América Latina`, `ransomware banco Europa`, `ataque banco ransomware Estados Unidos`
- Una consulta por cada **tema vigilado** (§5.4), p. ej. `ARTEX ciberataque`.
- Portugués: `ataque hacker banco`, `vazamento de dados banco`, `golpe Pix malware`.
- **Respaldo de sitios que bloquean al servidor** (Cloudflare u otros): consulta `site:dominio` en Google News para esa fuente, o ruta de RSSHub si existe.

### 4.9 Calidad de cada fuente (se mide, no se supone)

Cada fuente lleva su **precisión**: proporción de sus ítems que terminan en temas valorados «útil» o incluidos en el resumen, en 60 días. Una fuente con > 50 ítems y precisión < 5 % baja un nivel de forma automática; con < 1 % se propone desactivarla (en el panel, no sola). Se muestra en Sistema.

## 5. Funcionamiento

### 5.1 Lectura

`trabajador_inteligencia()` (hilo nuevo, como `trabajador_referentes`): recorre las fuentes según `cada_min` (nivel 1: 60 min; KEV: 6 h; blogs y prensa: 2 h; Google News: 4 h; X: 3 h), con `http_get`, tiempo límite 30 s y límite de tamaño (2 MB por respuesta).
- **RSS y Atom:** `_rss_items` solo recorre `<item>` (RSS 2.0). Hay que crear `_feed_items(xml)` que entienda también Atom (`{http://www.w3.org/2005/Atom}entry`, enlaces en `link@href`, fecha en `updated`/`published`) y RDF/RSS 1.0. Rechazar XML con `<!DOCTYPE` o `<!ENTITY` (defensa contra entidades maliciosas).
- **GET condicional:** guardar `ETag` y `Last-Modified` por fuente y enviar `If-None-Match` / `If-Modified-Since`; un 304 no cuenta como error.
- **Errores:** reintento con espera creciente (5, 15, 60 min); tras 3 fallos seguidos, la fuente se lee 1 vez cada 6 h hasta que vuelva.
- **Siembra:** la **primera lectura** de cada fuente solo registra lo que hay (marca `incluido_resumen = 'siembra'`); no genera temas nuevos ni avisos. Así el primer resumen no trae 300 cosas viejas.
- **Antigüedad:** se ignoran ítems con fecha > 7 días al capturarlos (salvo KEV y temas vigilados). Ítems sin fecha toman la fecha de captura.
- **Google News:** sus enlaces son redirecciones; el `id` del ítem es sha1 de (título normalizado + medio), no de la URL.

Cada fuente actualiza `ESTADO["intel_fuentes"][id] = {ok, revisado, nuevos, error}` y se muestra en el panel. **No** se envía «Fuente caída» por cada fuente (serían avisos continuos con ~100 fuentes): solo un aviso si (a) CISA KEV o CISA avisos llevan > 24 h sin leerse, o (b) más del 30 % de las fuentes falla a la vez (problema del servidor o de red).

### 5.2 Almacenamiento

Tabla `intel_items`:
`id` (sha1 de la URL normalizada), `fuente`, `nivel`, `url`, `titulo`, `texto` (máx. 4000 caracteres), `fecha`, `capturado`, `idioma`, `region` (pe|vecino|referencia|global), `tipo` (§2), `sector_fin` (0/1), `cves` (json), `actores` (json), `herramientas` (json), `tecnicas` (json: IDs ATT&CK validados, §5.6), `paises` (json), `puntaje` (0–100), `tema` (id del tema), `resumen_ia`, `valoracion` (relevante|irrelevante|null), `valorado_por`, `incluido_resumen` (fecha).

Tabla `intel_temas` (agrupa varias publicaciones sobre lo mismo):
`id`, `titulo`, `tipo`, `primera`, `ultima`, `n_fuentes`, `nivel_max` (el mejor nivel de fuente), `estado` (nuevo|en_desarrollo|estable|archivado), `vigilado` (0/1), `palabras` (json: alias para búsqueda, p. ej. ["artex"]), `resumen`, `que_hacer`, `notas`, `confianza` (§5.7), `accion_sbs` (§5.8), `huella` (json del último estado avisado, §8), `titulo_es`.

Retención: texto completo solo para ítems con puntaje ≥ 40; el resto guarda título + 500 caracteres. Ítems con puntaje < 40 se borran a los 30 días; el resto a los 180. Temas vigilados y sus ítems: sin límite. Índices en `intel_items(fecha)`, `intel_items(tema)`, `intel_temas(ultima)`.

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
4. **IA — se llama por TEMA, no por ítem** (después del paso 5; solo temas nuevos o con cambio material, puntaje ≥ 40, máx. 40 llamadas por día; se le pasan los títulos y primeros párrafos de hasta 5 ítems del tema): `_ia_post` con el mismo patrón de proveedores y modelos que `_ia_ciberincidente`. Pide JSON: `{relevante: bool, tipo, resumen_es (máx. 60 palabras), por_que_importa (máx. 40), que_revisar: [máx. 3 acciones preventivas genéricas], tema_sugerido, actores, herramientas, tecnicas_attack: [IDs]}`. Las técnicas se validan contra el catálogo (§5.6). Ejemplos tomados de las valoraciones del analista (§7). Si no hay IA: el tema queda con el puntaje base y un resumen que es el primer párrafo de su mejor fuente.
   - **Inyección de instrucciones:** el texto de las fuentes es dato no confiable. La respuesta de la IA solo se usa si es JSON válido con los campos y tipos esperados; textos truncados a su largo máximo; nunca dispara acciones (no puede subir el nivel por encima de lo que dan las reglas + 1 escalón).
   - La IA también devuelve `titulo_es` (título del tema en español, máx. 12 palabras) para el panel y el aviso.
5. **Agrupar en temas:** mismo CVE → mismo tema; mismo nombre de herramienta o actor → mismo tema; si no, similitud de título ≥ 0,5 (función `_similar` ya existe) en 7 días.

Umbral para el resumen diario: tema con puntaje ≥ 60, o tema vigilado con novedades. **Calibración (fase 3):** con 7 días reales, ajustar pesos y umbral para que el resumen tenga en promedio 2–5 temas por día y nunca más de 8; dejar los valores en `CONFIG["inteligencia"]["puntaje"]` y anotarlos en §13. Ejemplo que debe pasar: incidente en un banco chileno reportado por una sola fuente de prensa (nivel 3 + sector + vecino = 55) → subir región «vecino» a +25 o bajar el umbral; decidirlo con datos.

### 5.4 Temas vigilados (prospectiva)

Lista que el analista mantiene (panel, botón "Vigilar este tema"). Se siembra con **ARTEX**. Para cada tema vigilado:
- se añade su consulta a Google News y a X;
- cualquier publicación nueva sube el tema al resumen ("ARTEX: nuevo aviso de CISA; ahora con 23 países afectados");
- la ficha del tema muestra la línea de tiempo, fuentes, indicadores y "qué revisar".

### 5.5 Enlace con incidentes

Cuando el módulo de incidentes abre un caso de ciberseguridad en Perú, se buscan temas de los últimos 90 días con la misma herramienta, actor, CVE o técnica. Si hay coincidencia, la ficha del caso muestra "Posible relación: tema ARTEX" (sin afirmarlo en el aviso).

### 5.6 MITRE ATT&CK (clasificación de técnicas)

ATT&CK no es fuente de novedades: es el vocabulario común para clasificarlas.

- **Catálogo:** `enterprise-attack.json` (STIX 2.1) del repositorio oficial `mitre-attack/attack-stix-data` en GitHub; también `mobile-attack.json` (troyanos bancarios en Android). **No se procesa en el servidor:** la VM tiene 952 MB de RAM (≈ 365 MB libres) y el JSON de ATT&CK (~45 MB) ocupa varios cientos de MB al cargarlo. Se crea un script `scripts/attack_catalogo.py` que se corre **en la Mac** (o en el build de Docker), lee los JSON oficiales y genera `attack_catalogo.json` compacto (solo id, nombre, tácticas, alias, mitigaciones, url; < 2 MB), que se versiona en el repo. ATT&CK publica 2 versiones al año: se regenera cuando salga una nueva (el módulo avisa en el panel si `attack-stix-data` tiene versión más nueva que la del catálogo). El servidor carga el compacto en una tabla `attack_catalogo`: `id` (p. ej. T1190, T1078.004), `nombre`, `tactica(s)`, `tipo` (tecnica|grupo|software|mitigacion), `alias` (json), `mitigaciones` (json de M-IDs), `url`.
- **Asignación:** (1) por reglas, si el texto cita un ID (`T\d{4}(\.\d{3})?`); (2) por la IA (§5.3 paso 4), máximo 5 técnicas por ítem. **Solo se guardan IDs que existen en el catálogo**; los demás se descartan. Un tema acumula las técnicas de sus ítems.
- **Alias de actores y herramientas:** los `alias` de grupos y software del catálogo alimentan la extracción de actores/herramientas (§5.3 paso 2) y la agrupación en temas (§5.3 paso 5): publicaciones que usan nombres distintos del mismo grupo caen en el mismo tema.
- **"Qué revisar":** a cada técnica se le adjuntan sus mitigaciones del catálogo (nombre en español traducido por la IA una sola vez y guardado). La IA las usa para redactar las acciones preventivas del tema.
- **Incidentes del Perú:** el módulo actual también asigna técnicas a los casos de ciberseguridad (misma función), para comparar lo local con lo internacional y para el enlace del §5.5 (coincidencia de técnicas como criterio adicional).
- **Limitaciones:** la asignación por IA es aproximada (indicativa, para tendencias). ATT&CK cubre intrusiones a la entidad, no fraude a clientes (estafas, suplantación, robo de cuentas): ese tipo de amenaza se sigue clasificando con las categorías propias del monitor. En la fase 1, revisar si MITRE publicó un marco específico de fraude financiero y, si existe en formato abierto, evaluarlo para esa parte.
- **Panel:** en la pestaña Inteligencia, cuadro "Técnicas más vistas (30 días)" por táctica, con variación frente a los 30 días previos y separación región/mundo; en cada tema, chips con las técnicas (enlace a attack.mitre.org).
- **Aviso diario:** no lista técnicas (ruido); solo si una técnica sube con fuerza en la región se incluye una línea: «En aumento en la región: robo de credenciales en la nube (T1078.004), 7 temas en 30 días».

### 5.7 Confianza del tema (cómo de seguro es lo que se dice)

Se calcula por reglas con las fuentes del tema y se muestra siempre (en el aviso, con un símbolo):
- **✔ Oficial:** al menos una fuente nivel 1 (autoridad o supervisor).
- **◆ Investigación:** al menos una fuente nivel 2 con análisis propio.
- **○ Prensa:** solo nivel 3 (≥ 2 medios independientes).
- **△ Sin corroborar:** una sola fuente de prensa, o solo redes/rastreadores.

Motivo: ARTEX llegó a Adrián por un resumen de Google que citaba un blog y un video de Facebook. Un tema «△» puede ir en el resumen si es vigilado o de alto impacto, pero marcado como tal, y el módulo sigue buscando corroboración (consulta diaria del tema en Google News y fuentes nivel 1–2).

### 5.8 Acción sugerida para la SBS

La IA (y, sin IA, las reglas) propone una de tres, que el analista puede cambiar en la ficha:
- **Informativo:** contexto, no requiere acción.
- **Revisar internamente:** pedir al equipo técnico verificar exposición o controles (p. ej. KEV de un producto del inventario).
- **Evaluar alerta al sistema:** podría ameritar comunicar a las entidades supervisadas (campaña activa en la región contra banca, herramienta usada contra bancos, aviso de supervisor par). La decisión siempre es del analista; el monitor nunca comunica a terceros.

### 5.9 Resumen semanal de tendencias (prospectiva)

Lunes 08:00, solo si hubo ≥ 3 temas en la semana. Contenido (máx. ~1500 caracteres): los 3 temas de mayor puntaje de la semana, técnicas ATT&CK en aumento (región vs. mundo), actores/familias más activos en la región, vulnerabilidades KEV de productos del inventario aún vigentes, y qué pidieron los supervisores pares. En el panel, botón **Exportar boletín** (Markdown y Word/PDF) para circular internamente tras revisión.

## 6. Inventario tecnológico (para priorizar vulnerabilidades)

`CONFIG["inteligencia"]["inventario"]`: lista de fabricantes/productos frecuentes en la banca peruana, **genérica y no confidencial** (no por entidad). Semilla: Fortinet FortiOS/FortiGate, Palo Alto PAN-OS, Cisco ASA/FTD/IOS XE, Citrix NetScaler, Ivanti Connect Secure, F5 BIG-IP, Microsoft Exchange/SharePoint/Windows Server/Entra ID, VMware ESXi/vCenter, Oracle WebLogic/Database, IBM (MQ, WebSphere, AIX), SAP, Atlassian Confluence/Jira, MOVEit/GoAnywhere (transferencia de archivos), Veeam, SonicWall, Check Point, Apache Tomcat/Struts, Java/Log4j, Kubernetes. El analista puede editarla en el panel (pestaña Sistema).

## 7. Retroalimentación

Igual que en alertas de ciberseguridad: en cada tema, botones **✓ Útil** / **✗ No relevante**; en el resumen diario, la valoración del aviso (`valorar_notificacion`, ya existe) se propaga a los temas incluidos. Las últimas 5 + 5 valoraciones son los ejemplos de la IA; un tema similar (≥ 0,5) a uno marcado "no relevante" pierde 30 puntos.

## 8. Aviso diario

- **Hora:** 08:00 Lima (fin del horario nocturno). Marca `intel_resumen|AAAA-MM-DD`; no se repite. Solo se guarda la marca si se entregó (como el resto).
- **Solo si hay novedades** (≥ 1 tema sobre el umbral). Si no hay, no se envía nada.
- **Sin repeticiones:** un tema ya avisado vuelve a salir solo con **cambio material** respecto de su `huella`: sube la confianza (p. ej. de △ a ✔), aparece Perú o un país vecino, se suma un KEV o un producto del inventario, sube el nivel, o se publican indicadores/mitigaciones oficiales. Se presenta como «Actualización: …».
- **Tope:** máx. 6 temas por aviso, ordenados por puntaje; el resto como «y N más en el panel».
- **Canal:** ntfy, `tipo="Inteligencia"`, nivel = el mayor de los temas, sin correo (excluir en `_va_a_correo`).
- **Formato** (máx. ~1500 caracteres; el detalle está en el panel):

```
Inteligencia ciber · 17/12 · 3 novedades
🔴 ✔ ARTEX (herramienta IA de intrusión) — Actualización: CISA publica indicadores; usada contra bancos en Brasil y México. Revisar: accesos VPN expuestos, credenciales cloud. → Evaluar alerta al sistema
🟠 ✔ CVE-2026-XXXX Fortinet FortiOS — explotada activamente (KEV). Revisar: parche y exposición a internet. → Revisar internamente
🟡 ◆ Chile: troyano bancario «X» en campaña contra clientes de banca móvil. Revisar: alertas a clientes. → Informativo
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

- ~100 fuentes; ~400–800 ítems nuevos por día. Con la retención de §5.2: ~1–2 MB/día; < 150 MB en régimen. Vigilar el tamaño de `quejas.db` (respaldos).
- **Memoria (VM de 952 MB):** leer fuentes **una a la vez**, nunca en paralelo; no cargar respuestas > 2 MB; `del` + `gc.collect()` tras cada fuente (como `revisar_fuentes_ciber`); nada de librerías nuevas pesadas (sin feedparser, pandas ni BeautifulSoup: `xml.etree` y `re`). Medir RSS del proceso antes/después en la fase 2; si sube > 50 MB, corregir antes de seguir.
- IA: ≤ 40 llamadas por día (por tema), con proveedores gratuitos ya configurados.
- Red: lecturas escalonadas (desfase inicial aleatorio por fuente) y GET condicional.

## 12. Plan de implementación (para el modelo que ejecute)

Reglas para quien implemente:
- Todo en `server.py` e `index.html`, siguiendo el estilo existente (funciones con docstring en español, `with _db_lock, db() as con`, `http_get`, `ESTADO`, `enviar_notificacion`). Los valores por defecto de configuración se declaran con el patrón existente `CONFIG.setdefault("inteligencia", {})…` (no existe `CONFIG_DEFECTO`). Funciones existentes a reutilizar: `_google_news`, `_rss_items` (ampliar como `_feed_items`), `_similar`, `normalizar`, `marca_imitada`, `_ia_proveedores` / `_ia_falta_clave` / `_ia_modelos` / `_ia_post` (patrón en `_ia_ciberincidente`), `valorar_notificacion`, `_va_a_correo` (excluir tipo "Inteligencia").
- **No cambiar el comportamiento de los módulos existentes** (quejas, interrupciones, ciberseguridad, FEN). Antes de cada commit: `python3 -c "import ast; ast.parse(open('server.py').read())"`, prueba de sintaxis del JS de `index.html` con node, y arrancar el servidor en la copia aislada verificando que `/` responde y que `/api/ciber` sigue igual.
- Probar **solo en copia aislada**, en la VM (`ssh -i ~/.ssh/monitor_azure adrian@136.114.162.86`, siempre con `timeout`): `D=$(mktemp -d)`; `docker cp monitor-monitor-1:/app $D/t`; copiar encima el `server.py` nuevo y el script de prueba; respaldar la base con `sqlite3.backup` dentro del contenedor a `/tmp/copia.db` y `docker cp` a `$D/quejas.db`, más `/data/config.json`; ejecutar `docker run --rm -e DATA_DIR=/d -e NOTIFY_NTFY_TOPIC= -v $D:/d -v $D/t:/t -w /t --entrypoint python3 <imagen del contenedor> /t/prueba.py` (añadir `--env-file /opt/monitor/monitor.env` solo si la prueba necesita IA). El script importa `server.py` con importlib y reemplaza `enviar_notificacion` y `_hay_canal_aviso`. Borrar `$D` al terminar.
- Hacer commit local por fase. **No hacer push ni desplegar sin un "sube" explícito de Adrián.**
- No escribir secretos en el repositorio; las claves (OTX, MalwareBazaar) van en `/opt/monitor/monitor.env` y las ingresa Adrián.

**Fase 0 — Catálogo ATT&CK (en la Mac, 1 commit).** `scripts/attack_catalogo.py` + `attack_catalogo.json` compacto (§5.6).

**Fase 1 — Fuentes (1 commit).**
1. Script de verificación que lee cada URL de §4 y reporta: código HTTP, formato detectado, nº de ítems, fecha del más reciente. Ejecutar desde la VM (red del servidor).
2. Corregir URLs, buscar el RSS real de las marcadas "buscar RSS", descartar las que no sirvan. Registrar el resultado en §13 de este documento.
3. Guardar la lista final en `CONFIG.setdefault("inteligencia", {}).setdefault("fuentes", [...])`.

**Fase 2 — Lectura y almacenamiento (1 commit).** `_tabla_intel(con)`, lectores `intel_leer_rss`, `intel_leer_kev`, `intel_leer_ransomware`, `intel_leer_google`, `trabajador_inteligencia`, integración con `vigilar_fuentes`. Prueba: 24 h simuladas en copia → conteo por fuente sin errores.

**Fase 3 — Clasificación, puntaje, temas (1 commit).** Reglas §5.3 pasos 1–3 y 5; temas §5.2; tema vigilado ARTEX sembrado. Prueba: con los ítems de la fase 2, listar los 20 temas de mayor puntaje y revisar a mano que no haya marketing ni duplicados.

**Fase 4 — IA, ATT&CK y retroalimentación (1 commit).** §5.3 paso 4, §5.6 y §7. Prueba adicional: todas las técnicas guardadas existen en el catálogo; ARTEX recibe técnicas coherentes (acceso inicial / credenciales). Prueba: 30 ítems; comparar con juicio manual; ≥ 80 % de acuerdo.

**Fase 5 — Aviso diario e inmediato (1 commit).** §8. Prueba: generar el texto del resumen con datos de la copia y mostrarlo a Adrián antes de activar.

**Fase 6 — Panel (1 commit).** §9 y enlace con casos §5.5.

**Criterios de aceptación finales:**
- **Prueba retrospectiva:** con Google News acotado por fechas (`after:2026-11-01 before:2026-12-01`) y las fuentes que conserven historial (KEV, CISA, RSS con muchos ítems), simular noviembre de 2026: ARTEX debe aparecer en el resumen del día de la alerta del FBI (o del día siguiente) con confianza ✔ o ◆.
- La memoria del proceso no crece más de 50 MB con el módulo activo (medido 24 h).
- Un día sin novedades sobre el umbral no genera aviso.
- Ningún aviso supera ~1500 caracteres; ningún aviso de inteligencia va por correo.
- Ninguna fuente caída detiene el resto.

## 13. Registro de verificación de fuentes

Verificación del 16/12/2026 desde el servidor (VM, la misma red desde la que leerá el monitor), con `scripts/verificar_fuentes.py`: código HTTP, formato, número de ítems y fecha del más reciente. Se probaron ~190 URL en tres rondas; quedan **100 fuentes activas** en `CONFIG["inteligencia"]["fuentes"]` (lista base `INTEL_FUENTES` en `server.py`) y la última pasada de la lista final dio 94 de 96 URL con contenido reconocible (las dos restantes se explican abajo: NVD sin filtros pesa más de 3 MB por diseño —el lector pide solo CVE críticos de 24 h— y OpenPhish es texto plano). No hay lectura de páginas HTML: toda fuente sin feed se descarta o se cubre con Google News acotado a su sitio.

**Activas (URL final y observaciones)**

| Grupo | Fuentes | Observaciones |
|---|---|---|
| Autoridades EE. UU. | CISA avisos `cisa.gov/cybersecurity-advisories/all.xml`, CISA KEV (JSON), CISA noticias `cisa.gov/news.xml`, FBI IC3 PSA `ic3.gov/PSA/RSS`, FS-ISAC `fsisac.com/newsroom/rss.xml` | El feed de avisos de CISA pesa 3 MB: se lee en flujo (primeros 2 MB, que traen los ítems más nuevos). KEV pesa 2 MB (tope 3 MB). IC3 publica pocos PSA (el más reciente del 05/12). |
| Autoridades Europa | CERT-EU (inteligencia y avisos), Europol `europol.europa.eu/cms/api/rss/news` (la URL de §4.1 redirige), CERT-FR (alertas, avisos y CTI; **cambió de dominio**: `cert.cyber.gouv.fr/.../feed/`), NCSC Reino Unido (informes y noticias), NCSC Países Bajos | Los feeds de producto (CERT-EU avisos, CERT-FR, NCSC-NL) solo entran si nombran un producto del inventario o una explotación (filtro `inventario`). |
| Otras autoridades | Canadá CCCS (Atom `cyber.gc.ca/api/cccs/atom/v1/get?...`), JPCERT/CC `.../english/rss/jpcert-en.rdf`, Singapur CSA `csa.gov.sg/alerts-and-advisories/alerts/rss.xml`, CERT.br `cert.br/rss/certbr-rss.xml`, EcuCERT `ecucert.gob.ec/feed/` | CERT.br y EcuCERT publican poco (último ítem de nov. y may. 2026). |
| Supervisores pares | BCE Supervisión Bancaria `bankingsupervision.europa.eu/rss/press.html`, EBA `eba.europa.eu/rss.xml`, OCC (boletines y noticias), Reserva Federal, Bank of England/PRA, HKMA, FSB, BIS | Filtro `ciber`: de cada uno solo entra lo que habla de ciberseguridad, incidentes o resiliencia. |
| Autoridades vía Google News (`site:`) | Latinoamérica (csirt.gob.cl, colcert.gov.co, cert.br, gob.pe, ecucert, gob.mx, argentina.gob.ar), supervisores (dfs.ny.gov, cmfchile.cl, superfinanciera.gov.co, bcb.gov.br, cnbv.gob.mx, bcra.gob.ar, asfi.gob.bo, bde.es), INCIBE/CCN-CERT/MAS/NSA/FinCEN | Sustituyen a las que bloquean al servidor o no tienen feed. El nivel de cada ítem se toma del dominio del medio (un titular de `ic3.gov` es nivel 1). Google responde 429 en ráfaga: una consulta cada 45 s como mínimo. |
| Investigación (nivel 2) | Microsoft, Google/Mandiant `cloudblog.withgoogle.com/topics/threat-intelligence/rss/`, Unit 42, Talos, Securelist, Kaspersky Latam, ESET WeLiveSecurity (es y en), Check Point, SentinelOne, CrowdStrike, Proofpoint, Group-IB `group-ib.com/feed/blogfeed/`, Recorded Future, ThreatFabric `threatfabric.com/blogs/rss.xml`, Rapid7 `rapid7.com/rss.xml`, watchTowr, Arctic Wolf, The DFIR Report, Lumu, Zscaler `zscaler.com/blogs/feeds/security-research`, SANS ISC, Malwarebytes | WeLiveSecurity y The DFIR Report publican con baja frecuencia (último ítem de nov. y ago.). |
| Prensa (nivel 3) | The Record, BleepingComputer, The Hacker News, SecurityWeek, Dark Reading, CyberScoop, Help Net Security, BankInfoSecurity, Cybersecurity Dive, Infosecurity Magazine, Una al Día, Segu-Info (Atom), DPL News, Canaltech Segurança | |
| Vulnerabilidades | CISA KEV, ENISA EUVD (`euvdservices.enisa.europa.eu/api/exploitedvulnerabilities`), NVD API 2.0 (CVSS ≥ 9 y producto del inventario), PSIRT de Fortinet (`filestore.fortinet.com/fortiguard/rss/ir.xml`), Cisco y Palo Alto, EPSS (`api.first.org`, se consulta por lotes) | EUVD y NVD solo generan ítems si nombran un producto del inventario. |
| Ransomware y filtraciones | ransomware.live (víctimas recientes de todo el mundo + lista completa de CL, CO, EC, BO, BR, AR, MX, ES; se filtra sector financiero), RansomLook | La lista completa de EE. UU. pesa > 3 MB: EE. UU. sale de «víctimas recientes». Perú lo sigue cubriendo el módulo de ciberseguridad existente. |
| Indicadores y exposición | Feodo Tracker, Have I Been Pwned (`.pe` y entidades peruanas), OpenPhish (`raw.githubusercontent.com/openphish/public_feed/.../feed.txt`; marcas peruanas con `marca_imitada`) | Los indicadores van a la tabla `intel_ioc` (panel y CSV), no al aviso. |
| Redes | Mastodon `@briankrebs` (nivel 4). X por RSSHub: implementada y **desactivada** por defecto | X no se pudo verificar desde la VM (exige la sesión de X del RSSHub y comparte su cupo). |
| Google News (es/en/pt) | 9 consultas de §4.8 + una por tema vigilado | Las consultas poco frecuentes usan `when:14d` o `when:7d` en vez de `when:2d` (con 2 días devolvían 0 ítems); la deduplicación evita repetidos. |
| Con clave (se saltan sin la variable) | AlienVault OTX (`OTX_API_KEY`), MalwareBazaar (`MALWAREBAZAAR_KEY`) | Implementadas, **sin probar** (no hay claves). Sin la variable la fuente aparece «omitida» y no cuenta como falla. |

**Descartadas (y por qué)**

| Fuente | Motivo | Cobertura alternativa |
|---|---|---|
| NSA (avisos) | 403; el RSS devuelve 0 ítems | Avisos conjuntos en CISA; Google News `site:nsa.gov` |
| FinCEN | HTTP 404 en las rutas RSS probadas; la página no trae feed | Google News `site:fincen.gov` |
| ENISA noticias | sin RSS (404 en cuatro rutas) | Google News |
| INCIBE-CERT | tiempo agotado desde el servidor (3 URL) | Google News `site:incibe.es` |
| CCN-CERT | 403 | Google News `site:ccn-cert.cni.es` |
| BSI | el RSS de noticias da 404; el de CERT-Bund (WID) trae 250 avisos de producto: ruido | KEV/NVD/CERT-FR |
| PeCERT, CNSD (gob.pe) | 404 o sin feed | Google News `site:gob.pe` |
| CSIRT Chile | 403 (protección anti-bots) | Google News `site:csirt.gob.cl` |
| CMF Chile, ColCERT, CTIR Gov, Banco Central do Brasil, CERT-MX, CONDUSEF, CERT.ar, CERTuy, ASBANC | solo HTML (o con JavaScript), sin feed | Google News por sitio |
| NYDFS, FFIEC | 403 | Google News `site:dfs.ny.gov` |
| MAS Singapur | 404 | Google News `site:mas.gov.sg` |
| ACSC Australia | tiempo agotado | — |
| Microsoft MSRC | feed de todas las CVE (> 3 MB): ruido | KEV, NVD, EUVD |
| Citrix, Ivanti, F5, VMware/Broadcom, Oracle CPU, SAP | sin RSS público (404 o HTML) | KEV, NVD, EUVD |
| Trend Micro (DNS), Sophos X-Ops (tiempo agotado), IBM X-Force (certificado SSL no válido desde el servidor) | no responden desde el servidor | — |
| Zimperium, Lookout, Axur, Netcraft | 404 | — |
| Huntress, CISO Advisor | 403 | — |
| Metabase Q | la URL redirige a otro sitio | — |
| Scitum, Cleafy, Elastic Security Labs, CSO España, Tecmundo, KrebsOnSecurity | bloqueo anti-bots, solo HTML, > 3 MB, DNS, sin contenido o ruta que devuelve HTML | Krebs por Mastodon |
| Mastodon por etiqueta (#ransomware, #threatintel, #banking) y @campuscodi | el RSS responde vacío | — |
| FortiGuard (blog) | la ruta devuelve HTML | PSIRT de Fortinet |
| PhishTank, VulnCheck KEV, GreyNoise, Shadowserver | claves opcionales: decisión 5 (§14), no | — |
| GitHub Security Advisories, CVE List (cvelistV5) | opcionales/respaldo de NVD; no se implementan en esta etapa | NVD, EUVD, KEV |

**Marco de fraude financiero (§5.6, fase 1).** MITRE sí publicó uno: **F3 (Fight Financial Fraud Framework)**, del Center for Threat-Informed Defense, versión 1.3, en formato STIX abierto (`center-for-threat-informed-defense/fight-fraud-framework`, archivo `public/f3-stix.json`, ~250 KB, 153 técnicas en 8 tácticas). Se integró en el catálogo compacto: `scripts/attack_catalogo.py` también lo lee y sus técnicas (IDs `F1001`…) entran a `attack_catalogo.json` con dominio `f3`, de modo que el fraude a clientes (que ATT&CK no cubre) puede clasificarse con ellas. Las categorías propias del monitor siguen siendo la clasificación principal del fraude.


## 14. Decisiones pendientes de Adrián

1. Aviso inmediato (§8): ¿activado por defecto?
2. Claves gratuitas de AlienVault OTX y MalwareBazaar: ¿se crean? (Las crea e ingresa Adrián.)
3. Inventario tecnológico (§6): ¿se ajusta la semilla?
4. Resumen semanal de tendencias y boletín exportable (§5.9): **incluidos** (16/12/2026), junto con el panorama mensual (§16.3), en la fase 8.
5. Claves gratuitas opcionales (PhishTank, VulnCheck, GreyNoise): ¿se crean?
6. Memoria del servidor: si en la fase 2 el módulo no cabe en ~365 MB libres, ¿se sube la VM (más costo) o se reduce el número de fuentes?

## 15. Fase 7 — Proveedores y sistemas críticos (terceros del sistema financiero)

Pedido de Adrián (16/12/2026): vigilar **disponibilidad, incidentes, comunicados y vulnerabilidades** de los terceros críticos, internacionales y nacionales. **Solo fuentes gratuitas** (decidido): páginas de estado oficiales, comunicados, cuentas oficiales y de Downdetector en X, prensa. La API de Downdetector (Ookla, de pago) y StatusGator quedan fuera.

**Downdetector:** sus sitios (downdetector.pe, .com, .com.br) responden 403 al servidor (protección anti-bots): **no se leen ni se intenta eludir el bloqueo**. Se usan sus cuentas de X (@downdetector, @downdetectores; ya en `MONITORES_CAIDA`) y otras del mismo tipo (@statusisdown, @isitdownrightnow, @outage_report).

### 15.1 Mapa de terceros críticos

`CONFIG["terceros"]` = lista editable desde el panel (Sistema) de `{id, nombre, categoria, alias (para detectar menciones), estado: {tipo, url}, cuentas_x, sitio_comunicados, regiones (filtro), productos_inventario}`. Semilla:

| Categoría | Terceros | Fuente de estado (verificada desde la VM el 16/12/2026) |
|---|---|---|
| Nube | AWS | RSS `https://status.aws.amazon.com/rss/all.rss` (200) — filtrar sa-east-1 (São Paulo), us-east-1, us-east-2 y servicios globales (IAM, Route 53, CloudFront) |
| | Microsoft Azure | RSS `https://azure.status.microsoft/en-us/status/feed/` (200; vacío si no hay incidentes) — filtrar Brazil South, East US, global |
| | Google Cloud | JSON `https://status.cloud.google.com/incidents.json` (200) — filtrar southamerica-east1 (São Paulo), southamerica-west1 (Santiago), global |
| | Oracle Cloud (OCI) | `ocistatus.oraclecloud.com` (la API Statuspage da 404): buscar su RSS en la fase; si no, X @OracleCloud + Google News |
| | IBM Cloud | RSS `https://cloud.ibm.com/status/api/notifications/feed.rss` (200, **1,1 MB**: leer en flujo, solo los primeros ítems) |
| Productividad y correo | Microsoft 365 (Outlook/Exchange Online, Teams, SharePoint, OneDrive, Entra ID) | `status.cloud.microsoft` es una app web sin API pública: X **@MSFT365Status** (cuenta oficial de incidentes) + Google News `"Microsoft 365" outage` |
| | Windows / Windows Update | Microsoft Release Health (problemas conocidos) — buscar feed; si no, Google News |
| | Google Workspace | `https://www.google.com/appsstatus/dashboard/incidents.json` (verificar) |
| | Zoom, Slack | Statuspage: `status.zoom.us/api/v2/summary.json` (200), `status.slack.com/api/v2.0.0/current` (200) |
| Red, CDN y seguridad | Cloudflare | Statuspage `https://www.cloudflarestatus.com/api/v2/summary.json` (200) — filtrar Lima (LIM), São Paulo, Santiago, Bogotá y servicios globales |
| | Akamai | Statuspage `https://www.akamaistatus.com/api/v2/summary.json` (200) |
| | Fastly | Statuspage da 403: X @fastlystatus + Google News |
| | Okta (identidad) | `status.okta.com` (HTML 200): buscar RSS/JSON; si no, X @okta |
| | CrowdStrike, Zscaler, Palo Alto (Prisma) | Sin estado público accesible: X oficiales + Google News + KEV/PSIRT (ya en el inventario) |
| Pagos internacionales | Visa, Mastercard, American Express, SWIFT, PayPal | Sin página de estado accesible (Visa/Mastercard no responden; SWIFT 403): comunicados de prensa, X oficiales, Google News (`Visa outage`, `caída Visa`) |
| Desarrolladores y comunicaciones | GitHub, Atlassian, Twilio (SMS/OTP), Salesforce | Statuspage/API: `githubstatus.com` (200), `status.atlassian.com` (200), `status.twilio.com` (200), `api.status.salesforce.com/v1/incidents/active` (200) |
| **Perú – pagos** | CCE (Cámara de Compensación Electrónica: transferencias interbancarias, inmediatas), BCRP (LBTR), Niubiz, Izipay, **YellowPepper** (Visa), Culqi, PagoEfectivo, Kashio, Tunki, BiM (Pagos Digitales Peruanos), Unibanca, Diners, Prosegur, Hermes | Casi ninguno publica página de estado (CCE y Culqi no responden al servidor). Fuentes: cuentas oficiales en X, comunicados en su web (lectura solo si tiene feed; si no, Google News `site:`), prensa, quejas de usuarios con su nombre (ya en `TERCERO_COMUN`) |
| **Perú – Estado** | RENIEC (validación de identidad), SUNAT, Migraciones, Págalo.pe (BN) | X oficiales (@ReniecPeru, @SunatOficial…), Google News, quejas |
| **Perú – telecomunicaciones** (SMS de verificación, conectividad de agentes y cajeros) | Movistar, Claro, Entel, Bitel | X oficiales, @downdetectores, Google News `caída Movistar`, quejas |
| Mercado de valores | Cavali, BVL | X oficiales y comunicados |

El implementador verifica cada fuente en la fase (mismo script de la fase 1) y completa la tabla con el resultado; añade lo que falte de la semilla si encuentra su página de estado.

### 15.2 Funcionamiento

- **Lectura:** estado oficial cada 5 min (Statuspage y JSON), RSS cada 10 min, X y Google News cada 15–30 min. Mismas reglas de memoria y robustez de §5.1 y §11 (una fuente a la vez, tope de tamaño, GET condicional).
- **Normalización:** cada incidente de un tercero queda en la tabla `terceros_incidentes`: `id` (proveedor + id del incidente), `tercero`, `titulo`, `estado` (investigando|identificado|monitoreando|resuelto), `impacto` (menor|mayor|crítico, según la página), `regiones`, `servicios`, `inicio`, `actualizado`, `fin`, `url`, `fuente` (estado_oficial|comunicado|x|prensa|downdetector_x).
- **Filtro de relevancia:** solo regiones y servicios del mapa (p. ej. un incidente de AWS en Tokio no entra; uno global o en São Paulo sí). Los comunicados y posts deben hablar de falla, interrupción, degradación o incidente (reusar `PRENSA_FALLA`).
- **Ciclo del incidente:** se avisa al **abrirse** (estado oficial «investigando»/«identificado» con impacto mayor o crítico, o comunicado oficial, o ≥ 2 fuentes no oficiales en 30 min), al **escalar** (sube el impacto o se suman regiones relevantes) y al **resolverse**. Sin repetir actualizaciones menores.
- **Cruce con interrupciones (lo más valioso):**
  - Si hay un incidente abierto de un tercero y en la misma ventana (±60 min) hay casos de interrupción en ≥ 2 entidades, o en 1 entidad que usa ese servicio, el caso se marca **sistémico por tercero** con la causa nombrada: «Caída de BCP, Interbank y BBVA — coincide con incidente de AWS sa-east-1 desde las 10:12 (estado oficial)». Reemplaza la detección por palabras de `TERCERO_COMUN` cuando hay evidencia oficial.
  - Incidente de un tercero crítico **sin quejas todavía**: aviso de **alerta temprana** («Cloudflare reporta degradación en Lima; aún sin quejas de clientes bancarios»).
- **Vulnerabilidades e incidentes de seguridad de terceros:** el mapa alimenta el inventario (§6) y sube +20 el puntaje de los temas de inteligencia que nombren a un tercero crítico (cadena de suministro: MOVEit, Snowflake, la falla de CrowdStrike de 2024).
- **Avisos:** tipo `"Tercero crítico"`, por ntfy. Nivel por matriz:

| Impacto del incidente | Sin efecto visto en entidades | Con quejas o casos en entidades |
|---|---|---|
| Crítico / caída total | Grave | Crítico |
| Mayor / degradación importante | Medio | Grave |
| Menor | (solo panel) | Medio |

  Correo: solo cuando hay efecto en entidades con nivel Grave o Crítico (añadir esa regla a `_va_a_correo`). Respeta el horario nocturno.
- **Panel:** en la pestaña Monitoreo, franja «Terceros críticos» con semáforo por proveedor (verde / amarillo degradado / rojo caído), incidentes abiertos y últimos 7 días; en la ficha de un caso de interrupción, «Coincide con: incidente de …».

### 15.3 Pruebas y aceptación

- Verificación de fuentes desde la VM (resultado en esta sección).
- Prueba en copia aislada con un incidente simulado de AWS sa-east-1 y quejas simultáneas en 2 bancos → un solo caso sistémico con la causa nombrada; con el incidente solo (sin quejas) → alerta temprana; con un incidente en una región no vigilada → nada.
- Memoria: sin crecimiento > 20 MB adicional.
- Sin push ni despliegue sin «sube» de Adrián.

## 16. Fase 8 — Cobertura completa: taxonomía de amenazas, foros especializados y tendencias

Pedido de Adrián (16/12/2026): «todo lo que debo saber y es una amenaza para el sistema financiero y sus operaciones», incluidos foros especializados y tendencias.

### 16.1 Taxonomía de amenazas (campo `familia` en ítems y temas)

Cada tema se clasifica en una o más familias (reglas + IA, §5.3). Sirve para medir tendencias y para comprobar que no haya zonas ciegas.

| Familia (`familia`) | Incluye |
|---|---|
| `ransomware` | Cifrado, extorsión, sitios de filtración de grupos |
| `filtracion_datos` | Bases de clientes expuestas o en venta, accesos vendidos (*initial access brokers*) |
| `malware_bancario` | Troyanos bancarios de escritorio y **Android** (superposición de pantallas, transferencias automáticas), RAT, infostealers |
| `fraude_clientes` | Phishing/smishing/vishing, kits de phishing con robo de MFA (*adversary-in-the-middle*), SIM swap, toma de cuentas, fraude de pago autorizado, **fraude en pagos inmediatos (Yape/Plin, Pix)**, fraude con QR, redes de mulas |
| `ia_ofensiva` | Herramientas de ataque con IA (ARTEX), agentes autónomos, **deepfakes de voz y video** (suplantación de ejecutivos, evasión de verificación de identidad), identidades sintéticas |
| `vulnerabilidades` | Explotación activa (KEV), equipos de borde (VPN, firewalls), día cero |
| `cadena_suministro` | Proveedores de software y nube, paquetes maliciosos (npm, PyPI), MSP, terceros críticos (§15) |
| `disponibilidad` | DDoS, **hacktivismo** (campañas contra bancos o el Estado por motivos políticos o electorales), caídas de terceros |
| `pagos_tarjetas` | Ataques a redes de pago (SWIFT, cámaras de compensación), skimming, *jackpotting* de cajeros, carding, ataques de BIN |
| `cripto` | Robos a exchanges, *drainers*, lavado con criptoactivos |
| `estado_nacion` | Grupos patrocinados por Estados contra el sector financiero (p. ej. Corea del Norte: robos SWIFT y cripto), sanciones |
| `interno` | Amenaza interna, colusión con empleados |
| `desinformacion` | Rumores en redes que pueden provocar retiros masivos o pánico (se cruza con el módulo reputacional existente) |
| `prospectiva` | Riesgos de mediano plazo: computación cuántica («cosechar ahora, descifrar después», migración a criptografía poscuántica), concentración en pocos proveedores de nube, regulación nueva (DORA, NIS2, normas de supervisores) |

**Control de zonas ciegas:** el panel (Sistema) muestra cuántos ítems y temas tuvo cada familia en 30 días. Una familia con 0 ítems en 30 días genera una nota en el resumen semanal («sin novedades de `pagos_tarjetas` en 30 días: revisar fuentes») para que el implementador o el analista añada fuentes.

### 16.2 Foros y comunidades especializadas

**Comunidades abiertas (se leen directamente, gratis):**
- Hacker News filtrado por palabras clave: `https://hnrss.org/newest?q=bank+OR+breach+OR+ransomware+OR+exploit&points=50` (y consultas por tema vigilado).
- Reddit: r/netsec, r/cybersecurity, r/blueteamsec, r/msp (alertas tempranas de fallas de proveedores) vía `https://www.reddit.com/r/<sub>/.rss` — Reddit suele bloquear servidores en la nube: verificar; si bloquea, usar Google News `site:reddit.com` o descartar.
- Lobsters (etiqueta security): `https://lobste.rs/t/security.rss`.
- Mastodon infosec.exchange (ya en §4.7 bis).
- Comunidades profesionales: FIRST (foro mundial de equipos de respuesta), SANS Internet Storm Center (ya incluido), OWASP, LACNIC CSIRT / WARP (Latinoamérica), ISACA, FS-ISAC (ya incluido).

**Señales tempranas de herramientas y exploits nuevos (prospectiva tipo ARTEX):**
- GitHub, API de búsqueda (sin clave: 10 consultas/min; con token gratuito de Adrián: más): repositorios **nuevos o que ganan estrellas rápido** con temas `red-team`, `c2`, `phishing`, `pentest`, `offensive-ai`, `llm-agent` + palabras `bank`, `banking`, `pix`, `android-malware`. Un repositorio ofensivo con > 500 estrellas en 7 días o citado por ≥ 2 fuentes de §4 abre un tema `herramienta`.
- Exploits públicos para CVE: Exploit-DB `https://www.exploit-db.com/rss.xml` y el índice comunitario de pruebas de concepto en GitHub (`nomi-sec/PoC-in-GitHub`): una CVE del inventario que **gana exploit público** sube de puntaje aunque aún no esté en KEV.
- Paquetes maliciosos (cadena de suministro de desarrollo): OSV.dev (`https://api.osv.dev`) y GitHub Advisories tipo *malware*, filtrados por paquetes que usen bancos (librerías de pagos, SDK de bancos, autenticación).

**Foros criminales y sitios de filtración:** se vigilan **directamente** según §17 (decisión de Adrián, 16/12/2026). Además se mantienen como fuentes complementarias quienes los vigilan y publican en abierto: VECERT, ransomware.live, RansomLook, canales de Telegram ya vigilados, y cuentas de rastreo (verificar en la fase: FalconFeeds, HackManac, Dark Web Informer, DailyDarkWeb y rastreadores de hacktivismo). Un servicio de pago de inteligencia de amenazas (Recorded Future, Flashpoint, KELA, SOCRadar, Group-IB, Axur) daría además acceso a secciones cerradas; decisión de la SBS.

**Exposición de las entidades en código público (opcional, requiere token gratuito de GitHub):** búsqueda de dominios de entidades peruanas en código público (credenciales, llaves o configuraciones filtradas). Solo se registra la URL y el tipo de hallazgo, nunca el secreto; aviso como `exposicion_peru`.

### 16.3 Tendencias (lo que estaba en §5.9, ahora incluido)

- **Resumen semanal** (lunes 08:00, §5.9): se adelanta a esta etapa. Añade las familias en aumento (variación de temas por familia, 7 y 30 días; región vs. mundo) y las técnicas ATT&CK en aumento.
- **Panorama mensual** (primer día hábil del mes, 08:00; ntfy + exportable a Word/PDF desde el panel): familias en aumento y en baja, herramientas y técnicas nuevas del mes, incidentes de referencia en la región y en países de referencia, vulnerabilidades críticas aún vigentes del inventario, terceros con más incidentes (§15), qué pidieron los supervisores pares, y **temas sugeridos para la agenda de supervisión** (redactados por la IA, revisados por el analista antes de circular).
- **Informes anuales y periódicos de referencia** (se detecta su publicación por RSS o Google News y se resumen en español al salir, con lo aplicable a la banca peruana): Verizon DBIR, ENISA Threat Landscape, Microsoft Digital Defense Report, Mandiant M-Trends, CrowdStrike Global Threat Report, IBM Cost of a Data Breach, Sophos State of Ransomware in Financial Services, WEF Global Cybersecurity Outlook, FMI (capítulo de ciberriesgo del Global Financial Stability Report), FS-ISAC Navigator, ESET Security Report Latinoamérica, Kaspersky Panorama de Amenazas Latinoamérica, Fortinet panorama de amenazas por país (cifras del Perú), informes de la OEA y el BID sobre ciberseguridad en la región.

### 16.4 Implementación y aceptación

- `familia` se agrega a `intel_items` e `intel_temas` (lista JSON) y al JSON de la IA (§5.3 paso 4).
- Nuevas fuentes de §16.2 verificadas desde la VM con `scripts/verificar_fuentes.py`; resultado en §13.
- Resumen semanal y panorama mensual: generar el texto con datos de la copia aislada y mostrárselo a Adrián antes de activar.
- Aceptación: cada familia de §16.1 tiene al menos una fuente o consulta que la cubra (tabla de cobertura en §13); prueba retrospectiva de ARTEX: además de Google News, ¿la señal de GitHub o Hacker News lo habría detectado antes que la prensa? (registrar el resultado aunque sea negativo).

## 17. Fase 9 — Vigilancia directa de foros criminales, sitios de filtración y canales

Decisión de Adrián (16/12/2026): vigilar directamente dónde se venden o publican datos, accesos y herramientas que afecten al sistema financiero peruano.

### 17.1 Qué se lee
1. **Sitios de filtración de grupos de ransomware y extorsión** (.onion, públicos, sin cuenta): la lista de direcciones se toma de los grupos que publican ransomware.live / RansomLook (`/api/groups`). Se leen solo las páginas índice (nombre de víctima, fecha, país/sector, descripción). Se buscan entidades del SF peruano, sus proveedores (§15) y dominios `.pe`.
2. **Foros de venta de datos y accesos** (clearnet y .onion: sucesores de BreachForums, XSS, Exploit, RAMP, DarkForums, LeakBase y los que aparezcan en deepdarkCTI): se leen las **secciones públicas visibles sin iniciar sesión** (títulos de hilos en «Databases», «Leaks», «Access», «Market»). Búsqueda por nombres de entidades, marcas (Yape, Plin…), dominios, «Peru/Perú», «bank/banco».
3. **Canales de Telegram** de venta de datos, hacktivismo y filtraciones: se amplía la lista de `ciber_telegram_sesion` (sesión ya configurada) con canales públicos del tipo (lista inicial a partir de deepdarkCTI, sección Telegram, y de los canales que citan VECERT y los rastreadores).
4. **Foros que exigen cuenta:** solo si Adrián o la SBS crean la cuenta (el asistente no crea cuentas) y la ingresan en el servidor con el diálogo oculto (variables `FORO_<ID>_USER` / `FORO_<ID>_PASS`, como el correo). El módulo inicia sesión solo para leer.

### 17.2 Reglas técnicas (obligatorias)
- **Tor** como contenedor aparte en el compose (`tor`, proxy SOCKS interno, sin puertos expuestos, límite de memoria 64 MB). El monitor accede a .onion solo a través de ese proxy (`socks5h://tor:9050`); sin librerías nuevas pesadas (usar `urllib` + un manejador SOCKS mínimo o `PySocks` si cabe en la imagen; medir).
- **Solo lectura de texto**: nunca se descargan archivos, muestras ni bases (ni adjuntos, ni enlaces de descarga, ni imágenes), no se ejecuta JavaScript, no se publica, no se responde, no se contacta a nadie.
- **No se eluden CAPTCHA ni protecciones anti-bots**: una página que las presente se marca `bloqueada` en el estado de la fuente y se cubre por las fuentes complementarias.
- Frecuencia baja (cada 1–3 h por sitio), cabecera de navegador estándar, tiempo límite 60 s (Tor es lento), una lectura a la vez.
- Se guarda solo lo necesario: título, fecha, actor/vendedor, entidad mencionada, volumen declarado, precio si figura y la URL (.onion) para el analista. Sin datos personales de clientes aunque aparezcan en la vista previa (se recortan antes de guardar).
- Las URL .onion en el panel se muestran como texto, no como enlace clicable.

### 17.3 Qué produce
- Un hallazgo que nombra una entidad del SF peruano, un tercero crítico o un dominio `.pe` del sector entra al módulo de **ciberseguridad existente** como alerta (`cuenta` = foro/grupo, fuente `foro`), con la misma evaluación de estado (Rumor → Reportado si trae muestra o detalle verificable → Corroborado con otra fuente) y el mismo filtro y valoración del analista.
- Lo que no es del Perú pero sí del sector financiero regional o una herramienta nueva entra a **inteligencia** (temas, familias, tendencias).
- Estado de cada sitio (ok / bloqueado / caído) en Sistema; sin avisos de «fuente caída» por estos sitios (cambian de dirección a menudo); se renuevan direcciones desde ransomware.live y deepdarkCTI cada día.

### 17.4 Aceptación
- Prueba en copia aislada (con red, vía el contenedor Tor de prueba): lectura de ≥ 10 sitios de filtración y de las secciones públicas de los foros accesibles; listado de cuáles quedaron `bloqueado` (CAPTCHA/anti-bot) o requieren cuenta.
- Memoria: Tor + lectores < 100 MB adicionales en total; si no cabe, reportarlo antes de seguir.
- Ningún archivo descargado; ningún dato personal guardado (revisar una muestra de 20 registros).

---

## Registro de implementación y verificación (fases 3 a 8, 17/12/2026)

**Calibración (8 días de datos reales, 701 ítems):** `umbral_tema` 40 y `umbral_resumen` 85 (con 60 y 70 entraban 16 a 33 temas por día: las tarjetas KEV republicadas por CCCS y el CERT-FR suman nivel 1 + KEV + autoridad). `vecino` 25 (igual que Perú). Los ítems sin relación con ciberseguridad (notas de gob.pe que llegan por Google News) se descartan por regla, las notas de un boletín con más de 3 CVE no unen temas distintos, y un tema vigilado solo recibe lo que lo nombra. Los resúmenes semanales de proveedores (p. ej. «Threat Intelligence Report») pierden 30 puntos y no entran al resumen diario. Un tema vigilado con novedades siempre entra al resumen (una vez, y luego solo con cambio material).

**Fuentes de la fase 7 (verificadas desde la VM el 16/12/2026):** activas con lector de estado oficial: AWS (RSS, filtrado a sa-east-1, us-east-1/2 y servicios globales), Google Cloud y Google Workspace (JSON), IBM Cloud y Oracle Cloud (RSS, `history.rss`), Azure (RSS; vacío sin incidentes), Cloudflare, Akamai, Zoom, GitHub, Atlassian, Twilio (Statuspage), Slack (`slack-status.com`), Salesforce. Solo por prensa y comunicados (Google News, sin estado público accesible): Microsoft 365, Okta (el RSS da 401), CrowdStrike, Visa, Mastercard, SWIFT y todos los terceros de Perú (CCE, BCRP, Niubiz, Izipay, YellowPepper, Culqi, PagoEfectivo, Unibanca, BiM, RENIEC, SUNAT, Migraciones, Movistar, Claro, Entel, Bitel, Cavali, BVL). **No hecho:** las cuentas oficiales de X de los terceros (requieren ampliar el lector de X existente); Downdetector no se lee (403), solo sus cuentas de X, que el módulo de quejas ya usa.

**Fuentes de la fase 8 verificadas:** Lobsters (200), Exploit-DB (200), GitHub Search (200, sin token), GitHub Advisories de malware (200), OSV (200), Google News para informes periódicos (200). Descartadas: hnrss.org (502), Reddit (404 y 429: bloquea servidores), FIRST (404), OWASP (404), LACNIC CSIRT (XML inválido), canales de Telegram `t.me/s/…` (redirigen: sin vista pública).

**Fase 9 (17/12/2026), prueba con contenedor Tor temporal en la copia aislada:** lista renovada: 108 sitios de filtración de grupos (ransomware.live) y 215 foros ONLINE (deepdarkCTI). Se leyeron 12 sitios de filtración y 8 foros: filtración 9 ok, 2 caídos, 1 bloqueado (anti-bot); foros 4 ok, 3 caídos, 1 bloqueado. Tor usó 21 MiB y el lector no creció sobre el RSS base. Varios foros y sitios son aplicaciones de JavaScript («Loading page») y de ellos solo se lee el texto estático. La lectura de foros que exigen cuenta queda preparada (variables `FORO_<ID>_USER/PASS`), pero el inicio de sesión no está implementado porque no existe una cuenta para probarlo.

## 18. Política de avisos (17/12/2026, pedido del analista)

| Qué | Cuándo llega |
|---|---|
| Eventos concretos: interrupción, pico de quejas, queja grave o crítica, ciberincidente que nombra a una entidad peruana (incluidos los hallados en sitios de filtración vía Tor), cierre de evento | Al momento, día y noche (con la retención de repetidos sin novedad) |
| Proveedor crítico con incidente mayor o crítico **y** caídas en entidades en la misma hora (efecto confirmado) | Al momento («Tercero crítico · … con efecto en entidades»); también por correo si es Grave o Crítico; aviso de resuelto |
| Inteligencia (temas, KEV en el inventario, campañas, herramientas) y proveedores con incidente **sin** efecto visto | Una sola notificación al día a las 12:00 (Lima), ordenada por relevancia para el mercado peruano: criticidad → Perú/vecino/referencia/global → sector financiero → KEV → inventario → puntaje. Secciones: «Para actuar», «Para anticipar», «Proveedores críticos» |
| Resumen semanal (lunes) y panorama mensual (primer día hábil) | Activos |

Los avisos inmediatos de inteligencia (§8) quedan apagados (`inteligencia.inmediato = false`): todo va en el resumen de las 12:00.

Ajustes del 17/12/2026 (avisos prospectivos): (a) un incidente **crítico** publicado en la página de estado oficial de un proveedor crítico (ya filtrado por las regiones y servicios que usan las entidades) suena al momento aunque aún no haya quejas (Grave), y vuelve a sonar como «con efecto en entidades» (Crítico) si luego aparecen caídas; los incidentes mayores sin efecto y los que solo trae la prensa siguen en el resumen de las 12:00. (b) Señal temprana de caída por quejas que se aceleran bajo el umbral (ver `_senal_temprana`).

## 19. Relevancia supervisora y Top 10 ATT&CK (19/12/2026)

Cada tema se clasifica por lo que significa para la supervisión del sistema financiero peruano en su conjunto (`intel_relevancia`), con evidencia explícita y sin forzar:

- **Actuar**: nombra a una entidad o proveedor crítico local con un hecho corroborado (también por un caso de ciberseguridad ya corroborado en el monitor); explotación activa (KEV) en tecnología del inventario; campaña corroborada contra el SF en el Perú.
- **Preparar**: lo anterior sin corroborar; vulnerabilidad crítica en el inventario sin explotación conocida; herramienta que explota tecnología del inventario; ataque corroborado al sector financiero de un país vecino (no cripto).
- **Vigilar**: explotación activa fuera del inventario; amenazas al sector fuera de la región; vulnerabilidades no críticas del inventario.
- **Contexto**: ciberseguridad general sin vínculo con el SF peruano; normas de otros reguladores e iniciativas institucionales (categoría «Regulatoria»).
- **Descartar**: sin señal de ciberseguridad (por título, resumen o fuente CERT/PSIRT).

La relevancia cambia en el tiempo: nueva evidencia la sube; sin novedades baja un escalón (Actuar 10 días, Preparar 21, Vigilar 30). Cada cambio queda en el historial del tema. Cada tema trae «Por qué» y «Acción del supervisor». El resumen diario se ordena y se divide en Actuar / Preparar / Vigilar; Contexto y Descartar no entran.

**Top 10 ATT&CK** (`intel_attack_top`, `/api/inteligencia/attack`): técnicas asignadas por palabras clave (aproximado; de los avisos de vulnerabilidad solo las de entrada) más los códigos que traen las fuentes. Incidencia = temas por semana; relevancia = temas ponderados por su relevancia supervisora (Actuar 5, Preparar 3, Vigilar 2, Contexto 1). Tendencia: últimas 2 semanas frente a las 2 anteriores; puesto frente a la primera mitad del período.
