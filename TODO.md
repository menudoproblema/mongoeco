# TODO

El alcance integrado para 6.1 y los detalles de actualización están en las
[notas de versión](docs/release-6.1.0.md). Las líneas de evolución que siguen
aquí incluyen optimizaciones de `$lookup`, nuevos backends y las propuestas
Search v2 y SPI v3. La [checklist de release](docs/release-checklist.md) recoge
los controles de publicación.

Estado actual del repo:

* fases históricas cerradas;
* capítulo `mongomock` cerrado y sin backlog operativo abierto;
* runtime local de `search` cerrado en su perímetro actual;
* backlog restante ya no es de cierre de fases, sino de evolución del producto.
* ya no se mantiene un `FOLLOWUPS.md` separado: los huecos de producto viven en
  `MISSING_FEATURES.md` y el backlog amplio/roadmap vive aquí.

La deuda arquitectónica activa y las fronteras que se vigilan ya no se
describen aquí. Su referencia canónica vive ya repartida en
`docs/architecture/`, especialmente en `api-surfaces.md`,
`storage-engines.md` y `testing-and-compatibility.md`.

## 1. Search: siguiente nivel

Objetivo: ampliar búsqueda local solo donde el siguiente salto aporte valor real, sin desdibujar el cierre del tier textual local ya documentado.

Pendientes:

* decidir si merece la pena ir más allá del contrato estable `search-v1` hacia
  paridad Atlas-like avanzada, sobre todo:
  * collectors distribuidos o dependientes de analyzers Atlas;
  * highlight dependiente del backend/analyzer remoto;
  * semántica todavía más rica de `autocomplete`
  * semántica todavía más rica de `wildcard`
  * opciones/flags todavía más ricos de `regex`
    (más allá del soporte local actual de `flags`/`options` y
    `allowAnalyzedField`)
* ampliar mappings locales más allá de:
  * `string`
  * `token`
  * `autocomplete`
  * `number`
  * `date`
  * `boolean`
  * `objectId`
  * `uuid`
  * `document`
  * `embeddedDocuments`
* decidir si el backend ANN local actual de `vectorSearch`, ya con
  ampliacion adaptativa de candidatos antes del fallback exacto, es suficiente
  o si necesita una siguiente fase mas ambiciosa;
* ampliar `explain()` solo si aparecen nuevos backends u operadores.

## 2. Rendimiento y planificación

Objetivo: mejorar throughput y coste operativo sin reabrir arquitectura base.

Pendientes:

* seguir mejorando pushdown/planning en SQLite y medir futuras optimizaciones de `$lookup`;
* revisar si compensa otra vuelta sobre fallback/materialización en agregación;
* estudiar mejoras adicionales de concurrencia/throughput en SQLite si el objetivo pasa de paridad funcional a ambición más cercana a producción;
* optimizar `vectorSearch` si deja de ser suficiente el backend ANN local
  actual o si los filtros post-candidato pasan a exigir una politica mas rica;
* seguir endureciendo el planner físico si aparecen consultas mixtas donde el pushdown parcial actual no baste.

## 3. Consolidación selectiva

Objetivo: subir señal y confianza en las zonas todavía más débiles.

Pendientes:

* subir cobertura selectiva en:
  * `src/mongoeco/core/search.py`
  * `src/mongoeco/engines/virtual_indexes.py`
  * `src/mongoeco/driver/transports.py`
  * `src/mongoeco/engines/sqlite.py`
* seguir apurando fidelidad BSON rara y semántica fina de comparación solo cuando haya casos reales o diferenciales que lo justifiquen;
* reforzar contraste diferencial con MongoDB real si se quiere aumentar confianza observable más allá de la paridad práctica actual.

## 4. Publicacion y producto

Objetivo: mantener releases publicas reproducibles y una politica de evolucion
coherente despues de `4.7.0`.

Pendientes:

* comprobar la configuración del Trusted Publisher en cada release. El
  [registro de 6.0.0](docs/release-6.0.0.md#evidencia-de-publicación) conserva la
  evidencia de la publicación anterior;
* seguir revisando packaging y metadatos en cada release;
* mantener documentacion publica de uso, alcance y posicionamiento;
* conservar el [roadmap 5.0](docs/roadmap-5.0.md) como referencia histórica y
  futura, sin tratarlo como entrega activa: la
  [decisión del Engine SPI](docs/architecture/engine-spi-v3-proposal.md) mantiene
  v2 y aparca v3; las candidatas de mantenimiento se evalúan por su valor propio;
* decidir si compensa publicar un adaptador CXP live opcional para `mongoeco`
  ahora que:
  * capabilities, operations y profiles ya salen del catálogo canónico
  * existe proyección de telemetría del driver al vocabulario `db.client.*`
  * y la responsabilidad de negotiation / lifecycle queda fuera del runtime
    base y pertenece al runner/orquestador;
* decidir qué hacer con:
  * `benchmarks/`
  * `mongoeco-rs/`
  * `MEMORIES.md`
* seguir ampliando ejemplos públicos reales si aparecen nuevos flujos
  representativos del producto.

## Anotaciones de estado

Ya no forman parte del backlog pendiente básico:

* pipeline-style updates en su subset documentado;
* `$merge` como stage terminal local de agregación;
* `$densify` y `$fill` en su subset local documentado;
* `currentOp` / `killOp` locales;
* `vectorSearch` local con backend ANN `usearch`, fallback exacto, `filter` y
  similitudes `cosine`, `dotProduct` y `euclidean`.
* projection avanzada de `find` en el subconjunto diario (`$slice`,
  `$elemMatch`, proyección posicional, `$meta: "textScore"`);
* `$collStats` como stage inicial de agregación local;
* índices `hidden` como metadata administrativa local;
* recorte explícito de ambigüedad pública en `3.x`:
  * surface raíz estable y deliberadamente curada en `mongoeco`,
    `mongoeco.compat` y `mongoeco.cxp.exchange`;
  * aliases legacy de transport en `mongoeco.*` retirados; imports de
    transport concentrados en `mongoeco.driver`.
  * contrato CXP exchange de 4.8: `mongoeco.cxp.exchange` exporta
    el catálogo `database/mongodb`; `mongoeco.compat` mantiene la proyección
    pública. Los import roots CXP anteriores se retiraron según la guía C4.
  * metadata pública por operación en CXP/compat cerrada como contrato
    tooling-grade para `profiles`, `operations` y `telemetry` (sin heurísticas
    implícitas en tooling).
* frontera CXP establecida de forma explícita:
  * `mongoeco` no negocia capabilities/profiles ni gestiona lifecycle de
    provider;
  * esas responsabilidades pertenecen a runner/orquestador;
  * cualquier provider CXP live, si existe, vive como adaptador externo.
* cierre operativo de la tanda de robustez para testing/runtime:
  * failpoints de driver de alto nivel simulables en runtime
    (`retryable`, `transient transaction`, `write concern timeout`,
    `server selection timeout`);
  * perfil compat estricto `mongoeco-mock-safe` para gating de tooling/tests;
  * replay diferencial local sobre baseline golden de Mongo real;
  * tests de determinismo para resultados/explain equivalentes en
    `MemoryEngine` y `SQLiteEngine`.

## 5. Backends y extensibilidad

Objetivo: abrir líneas nuevas de producto, ya fuera del backlog histórico.

Pendientes:

* valorar adaptadores o ejemplos de engines terceros reales sobre el SPI v2 y
  el kit de conformidad ya publicos; el contrato base y su canario independiente
  dejan de ser backlog;
* estudiar si un backend SQL adicional (`DuckDB`, `PostgreSQL`) compensa ahora que el contrato interno está más limpio;
* evaluar si el runtime de driver debe seguir creciendo como producto propio o quedarse como soporte local suficiente.
* valorar si el provider CXP live debe vivir:
  * en un paquete/adaptador externo (runner/orquestador)
  * o no existir mientras baste con catálogo, profiles y telemetría proyectada

## 6. Referencia futura: Rust

Esto queda explícitamente fuera del alcance actual, pero sí debe seguir visible como dirección futura.

Pendientes futuros:

* evaluar un backend Rust a grano grueso, nunca documento a documento;
* priorizar, si se aborda, fronteras como:
  * `scan/filter/sort` completos
  * comparación BSON por lotes
  * ejecución de runtime intensivo sobre colecciones grandes
* evitar una integración Python/Rust con llamadas por documento, porque el coste de cruce puede anular la mejora;
* decidir si `mongoeco-rs/` será:
  * backend opcional
  * librería separada
  * o núcleo futuro del motor embebido

## 7. Prioridades históricas de 4.10.0

Para la entrega 4.10.0, el objetivo acordado fue **escrituras fiables para
testkits**, además del soporte PyMongo 4.19 ya implementado. El
[plan acotado](docs/plan-write-parity.md) define corpus, cobertura actual,
criterios de aceptación y bloques. El [resultado de implementación](docs/write-parity-validation.md)
conserva las correcciones y su evidencia, y la ampliación de
[identidad y validación](docs/write-identity-validation.md) cubre los 82 escenarios
adicionales acordados. También están implementadas las
[ampliaciones de API PyMongo](docs/pymongo-api-conveniences.md)
(proyecciones por campos, comentarios en inserts y tipado Iterable).
También se ha completado el [soporte oficial de Python 3.15](docs/python-support.md),
con dependencias nativas comunes probadas en 3.13/3.14/3.15, y se fija octubre
de 2028 como fin de soporte de Python 3.13. Está implementado el
[contrato del kit pytest](docs/architecture/pytest-integration-proposal.md),
con fixtures wire, aislamiento y canario contra el wheel instalado. Incluye regresiones de cleanup
y concurrencia y un canario consumidor anónimo; los gates del candidato
se registran en su evidencia de implementación. El
[cierre 4.10.0](docs/release-4.10.0.md) consolida el alcance y la entrega.

Orden de las demás líneas de evolución después de esa entrega:

1. ampliar `search` solo si abre valor real de producto;
2. subir cobertura selectiva en `search` / `virtual_indexes` / `sqlite` / `transports`;
3. preparar publicación si el objetivo es sacar versión;
4. dejar Rust como línea futura, no como trabajo inmediato.

## 8. Criterios considerados para 5.0

El [roadmap histórico](docs/roadmap-5.0.md) recoge las alternativas de esa
etapa. Las [notas de 5.0](docs/release-5.0.0.md) describen la decisión adoptada.

Líneas a vigilar:

* validar cualquier contrato sucesor de forma opt-in antes de retirar contratos
  estables;
* evaluar si `$search` y `vectorSearch` pasan de subset util a superficie de
  producto claramente diferenciada;
* decidir si un provider CXP live opcional merece vivir como adaptador externo
  del runner/orquestador o no existir;
* reservar `5.0.0` para retiradas contractuales observadas y un cambio real de
  frontera, no para seguir ampliando de forma compatible el subset local.
