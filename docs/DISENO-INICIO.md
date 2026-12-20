# Pantalla INICIO: diseño (20/12/2026)

> **Implementada el 20/12/2026** (`inicio_calcular` / `/api/inicio` en server.py; pestaña 🏠 Inicio en index.html). Diferencias con este diseño en la v1: el territorio usa solo casos FEN; «Cobros y comisiones» no está como tema (no hay categoría); la caché es de 2 min y el historial se escribe cada 5 min.

Maqueta: `docs/maqueta-inicio.html`. Para verla con el mapa, sírvela junto a `static/geo/departamentos.json`. Sus datos son ilustrativos.

## 1. Propósito

En 10 segundos, el supervisor debe saber tres cosas sin abrir otra pestaña:

1. ¿Hay algo en rojo?
2. ¿Quién está afectado y en qué dimensión?
3. ¿Qué tengo que hacer?

INICIO no calcula nada nuevo: resume lo que ya miden Monitoreo, Ciberseguridad, Inteligencia, FEN y Casos. Cada luz abre el detalle en la pestaña que corresponde.

## 2. Estructura (de arriba abajo)

1. **¿Qué está pasando ahora?**
   - Una frase generada con reglas, sin IA: «1 entidad en rojo: … 1 en alerta: … 6 en vigilancia».
   - Fecha y hora de cálculo.
   - Fila de KPI: en rojo, en alerta, en vigilancia, casos abiertos, fuentes al día.
   - Chips de fuentes (● al día / ○ caída).
2. **Semáforo por entidad**, a la izquierda, ~2/3 del ancho.
   - Filas: entidades agrupadas (Bancos, Billeteras, Seguros, Estado y supervisión, Proveedores monitoreados).
   - Columnas: **Servicios financieros · Reputación · Ciberseguridad · 7 días**.
   - Primera fila «Sistema»: el peor estado de cada columna y cuántas entidades están fuera de lo normal.
   - Dentro de cada grupo se ordena por gravedad.
   - Bajo el nombre va el último cambio de color («↑ ciber a naranja 08:12»).
3. **Qué atender ahora**, a la derecha.
   - Hasta 5 ítems, ordenados por gravedad.
   - Cada ítem trae qué pasa y la acción en negrita.
   - Mezcla casos, ciber e inteligencia (Actuar).
4. **Tres perspectivas**, en una fila de tres tarjetas:
   - **Por tema:** luz, nombre, mini línea de 14 días (entidades afectadas por día) y número de hoy.
   - **Por territorio:** mapa de departamentos coloreado por estado, con la lista de los departamentos que no están en verde.
   - **Proveedores clave:** agrupados por categoría (Perú – pagos, Nube, Red y seguridad, Pagos internacionales, Estado). Arriba los que no están en verde, con su motivo; los verdes se resumen en «N operando normal».

Por debajo de 1.100 px de ancho todo pasa a una columna, en el mismo orden.

## 3. Semáforo: escala única (obligatoria)

| Luz | Nombre | Significa |
|---|---|---|
| 🟢 ✓ | Normal | Dentro de lo habitual. |
| 🟡 ! | Vigilar | Sobre lo normal o en desarrollo; aún sin efecto confirmado. |
| 🟠 !! | Alerta | Efecto probable o en curso; requiere seguimiento. |
| 🔴 ✕ | Crítico | Efecto confirmado o masivo; requiere acción del supervisor. |
| ⚪ ? | Sin datos | La fuente de esa dimensión está caída. **Nunca se pinta verde sin datos.** |
| ◌ – | No aplica | Por ejemplo, Servicios de la SBS o del BCRP. |

- Colores fijos de estado: verde `#0aac23`, amarillo `#fbb315`, naranja `#f18a59`, rojo `#dc3c3d`, gris `#b9b8b3`.
- Siempre van con su ícono y su palabra, nunca solo el color.
- Estos colores no se usan para nada más en el panel.

Correspondencias con los niveles que ya existen:
- `NIVEL_ORDEN` / reporte: Crítico → 🔴, Grave → 🟠, En seguimiento → 🟡, Normal → 🟢.
- Avisos: Crítico → 🔴, Grave → 🟠, Medio → 🟡, Leve / Informativo → 🟢.

Cada celda guarda:
- `nivel`;
- `titulo`, de 2 a 5 palabras;
- `motivo`, una línea con cifra y referencia («31 usuarios en 24 h (normal 8)»);
- `desde`, la hora en que tomó ese color;
- `enlace`, a la pestaña y el filtro correspondientes.

## 4. Reglas por dimensión (ventana: últimas 24 h; prevalece la peor regla que se cumpla)

### Servicios financieros (continuidad y operación)

- **🔴** si se cumple alguna:
  - un caso «Caídas e interrupciones» abierto con `estado_inc` = Ocurriendo y nivel Crítico;
  - `evaluar_interrupcion` da Crítico;
  - un patrón de fraude o de errores operativos (`evaluar_patron`) da Crítico.
- **🟠** si se cumple alguna:
  - una interrupción en curso de nivel Grave;
  - un caso «Quejas graves» o «Pico de quejas» abierto con nivel Grave;
  - un patrón Grave.
- **🟡** si se cumple alguna:
  - un caso de caída abierto de nivel Medio (intermitencia), o uno que bajó en las últimas 6 h;
  - un patrón «En seguimiento»;
  - quejas de 24 h sobre lo normal (`_flecha` = ↑).
- **⚪** si X está caído (fuente crítica principal de quejas).
- **◌** para SBS y BCRP.

### Reputación

- **🔴:** un pico de críticas (medida `criticas`, > 2σ) **y** cobertura en prensa nacional el mismo día (≥ 3 notas negativas).
- **🟠** si se cumple alguna:
  - un caso «Pico de menciones críticas» o «Quejas y riesgo reputacional» abierto;
  - críticas de 24 h por encima de 2× lo normal.
- **🟡** si se cumple alguna:
  - críticas sobre lo normal (`_flecha` ↑);
  - tres días seguidos al alza.
- **⚪** si X y Noticias están caídos a la vez.

### Ciberseguridad (por entidad)

- **🔴:** un caso de ciberseguridad con `estado_inc` Confirmado o Corroborado, abierto o con menos de 7 días.
- **🟠** si se cumple alguna:
  - un caso o alerta con estado Reportado (por ejemplo, un listado en un sitio de filtración, sin confirmar);
  - un caso confirmado de hace más de 7 días que sigue abierto.
- **🟡** si se cumple alguna:
  - estado Rumor;
  - un tema de Inteligencia en Actuar o Preparar que nombra a la entidad;
  - un antecedente repetido (relisting) en los últimos 30 días.
- **⚪** si la vigilancia de foros, filtraciones y referentes está caída más de 24 h.

### 7 días

Siete cuadritos con el peor estado de cada día entre las tres dimensiones. Requiere el historial de la §7.

## 5. Perspectivas

### Por tema

Filas fijas:
- Caídas e interrupciones
- Fraude
- Errores operativos
- Cobros y comisiones
- Ciberseguridad
- Reputación
- Lluvias y FEN

Para cada fila:
- **Luz:** el peor estado del tema entre todas las entidades.
- **Número:** entidades afectadas hoy (en 🟡 o peor). Para FEN, provincias con caso abierto.
- **Línea:** ese mismo número por día durante 14 días, tomado del historial.

### Por territorio

Las quejas casi nunca traen lugar: en 30 días, 0 de 2.514 tenían uno reconocible por `ubicar`. Por eso el mapa muestra **riesgo territorial**, con tres fuentes:

1. Casos «FEN · Riesgo operativo» abiertos. El nivel del caso da el color del departamento: Medio → 🟡, Grave → 🟠, Crítico → 🔴.
2. Hechos e interrupciones con lugar: noticias y avisos de las entidades que `ubicar` resuelve (por ejemplo, «agencias de Arequipa sin sistema»).
3. Agencias en zona expuesta: `exposicion_base`, cuando hay alerta de lluvia en ese lugar.

El color de un departamento es el peor de esas tres fuentes. Al lado va la lista de los departamentos que no están en verde, con su motivo. Clic en un departamento → pestaña FEN.

### Proveedores clave

Se toma de `terceros_api()` (TERCEROS_SEMILLA, unos 30 proveedores):
- **🔴** si se cumple alguna:
  - un incidente activo del proveedor **con efecto confirmado** en entidades peruanas, cruzado con interrupciones (la misma regla del aviso «Tercero crítico»);
  - un incidente que afecta su región de Sudamérica (`regiones`) y además coincide con caídas locales.
- **🟠:** un incidente activo en la página de estado del proveedor, en una región relevante, sin efecto local visto.
- **🟡** si se cumple alguna:
  - un incidente en otra región;
  - quejas o prensa que lo mencionan (por ejemplo, «Izipay no funciona») sin confirmar.
- **⚪:** su página de estado no responde.

Orden de los grupos: Perú – pagos, Nube, Red y seguridad, Pagos internacionales, Estado.

## 6. «Qué atender ahora»

Hasta 5 ítems, ordenados por luz y, dentro de cada luz, del más reciente al más antiguo. Se toman de:
- las celdas 🔴 y 🟠 de la matriz;
- los temas de Inteligencia en «Actuar», con su `que_hacer_sencillo`;
- los proveedores en 🔴.

Cada ítem tiene:
- un título «Entidad · qué pasa»;
- una línea con la cifra o la fuente;
- la **acción en negrita**: «Pedir el reporte de incidente», «Verificar con la entidad», «Confirmar el parche», «Seguir el caso».

Si no hay ítems, se muestra «Nada que requiera acción. Último hecho relevante: … (hace N h)».

## 7. Datos y cálculo

- **Endpoint:** `GET /api/inicio`, que devuelve todo en un solo JSON con caché de 60 s:
  - `generado`, `frase`, `kpis`, `fuentes`;
  - `matriz`: [{grupo, entidad, servicios, reputacion, ciber, dias7, ultimo_cambio}];
  - `atender`, `temas`, `territorio`, `proveedores`.
- **Cálculo:** cada 5 minutos, en `trabajador_notificaciones`, reutilizando las funciones existentes:
  - `evaluar_interrupcion`, `evaluar_patron`, `_filas_reporte`, `_umbrales_por_tramo(medida="criticas")`;
  - la tabla `casos`, `alertas_ciber`, `intel_relevancia`, `terceros_api`, `ubicar` y las marcas `fuente_caida|*`.
- **Historial:** tabla `semaforo_hist (fecha_hora, entidad, dimension, nivel, titulo, motivo)`.
  - Se escribe una fila **solo cuando cambia el color**.
  - De ahí salen «7 días», «último cambio» y las líneas de 14 días.
  - Se guarda 90 días.
- **Grupos de entidades:** agregar `grupo` a cada entidad en `config.json` (Bancos, Billeteras, Seguros, Estado y supervisión, Proveedores monitoreados). Si no hay grupo, va a «Otras».

## 8. Interacción

- Clic en una celda → la pestaña correspondiente filtrada por la entidad:
  - Servicios → Monitoreo o Casos;
  - Reputación → Análisis;
  - Ciber → Ciberseguridad.
- Al pasar el cursor, cada celda muestra su motivo completo y «desde hh:mm».
- Al pasar el cursor por un cuadrito de 7 días, se ven la fecha y el peor estado de ese día.
- INICIO es la pestaña por defecto al abrir el panel (`#inicio`).
- Se recarga sola cada 60 s y avisa «actualizado hh:mm».
- Modo oscuro: los mismos colores de estado; el fondo usa las variables del panel.

## 9. Lo que no hace

- No inventa una nota global ni promedia dimensiones: la peor luz manda y cada dimensión se ve por separado.
- No pinta verde una dimensión cuya fuente está caída: la pinta gris.
- No muestra el detalle técnico. Para eso están las pestañas.

## 10. Orden sugerido de implementación (esfuerzo bajo)

1. `semaforo_hist` y el cálculo de la matriz (§4), con prueba sobre una copia de la base.
2. `/api/inicio` con la matriz, la frase, los KPI y las fuentes.
3. La vista: tarjeta superior, matriz y «Qué atender».
4. Por tema y Proveedores (datos ya disponibles).
5. Territorio: mapa con FEN primero; luego hechos con lugar.
