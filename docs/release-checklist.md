# Release Checklist

Esta lista prepara una release sin obligar a publicar nada.

## 1. Alcance y narrativa publica

- revisar [README.md](../README.md) para que el
  caso principal de pruebas de aplicaciones, la persistencia local y sus
  límites sean explícitos; comprobar instalación desde PyPI y primer ejemplo;
- reconciliar las notas «upcoming release» y «próxima entrega» de las guías con
  la versión que se va a publicar, conservando la distinción entre un candidato
  probado y una distribución ya disponible;
- preparar la nota de la versión y documentar las acciones que exige la
  actualización. Para 6.1, véase [Actualización desde 6.0](release-6.1.0.md#actualización-desde-60);
- revisar [COMPATIBILITY.md](../COMPATIBILITY.md)
  y confirmar que runtime, compat catalog, docs y tests cuentan la misma
  historia;
- revisar [MISSING_FEATURES.md](../MISSING_FEATURES.md)
  y [TODO.md](../TODO.md) para que no mezclen ya
  backlog de producto con deuda arquitectonica cerrada.
- actualizar la versión en `src/mongoeco/_version.py`, fechar la sección
  correspondiente de `CHANGELOG.md` y comprobar que la guía de migración
  describe todos los cambios incompatibles de la release.

## 2. Packaging y artefactos

- fijar `SOURCE_DATE_EPOCH` al timestamp del commit y ejecutar
  `python -m build --no-isolation --sdist --wheel` dentro del entorno de build
  constrained;
- ejecutar los dos builds de forma secuencial en un checkout o en checkouts
  separados. Dos procesos `setuptools` concurrentes no pueden compartir los
  directorios temporales `build/` y `<distribution>-<version>/`;
- normalizar el sdist con `python scripts/normalize_sdist.py
  dist/mongoeco-*.tar.gz`, confirmar raiz unica, `PKG-INFO`, nombres NFC sin
  colisiones portables y ausencia de links; verificar que dos builds aislados
  producen wheel y sdist identicos byte a byte;
- ejecutar `python -m twine check dist/*`;
- calcular y conservar el SHA-256 de wheel y sdist;
- ejecutar:
  - `python scripts/smoke_installed_wheel.py`
  - `python scripts/smoke_installed_wheel.py --sdist`
- comprobar `pyproject.toml`:
  - descripción orientada al uso y `project.urls` para documentación,
    repositorio, incidencias y changelog;
  - README incluido en la metadata con enlaces absolutos hacia los archivos
    del repositorio, para evitar resolver `docs/...` bajo PyPI;
  - clasificaciones de Python soportado;
  - dependencia core de `usearch`;
  - extras opcionales vigentes;
  - inclusion de `LICENSE`, `py.typed` y schemas JSON publicos.
- ejecutar `python scripts/check_public_typing.py` y confirmar que usa el wheel
  instalado mediante `MONGOECO_TEST_INSTALLED_ARTIFACT=1`;
- ejecutar `python scripts/smoke_external_engine.py` contra el wheel instalado.
- ejecutar `python scripts/update_public_api_manifest.py --check` contra source
  y contra el wheel instalado; revisar cualquier diff semantico, no solo
  regenerar la fixture.
- validar `deprecation_catalog()` contra su schema y comprobar que wheel/sdist
  incluyen ambos recursos.
- ejecutar `python -m mongoeco.conformance` desde un directorio ajeno al
  checkout contra Memory, SQLite y el canario externo.
- abrir una copia de la fixture SQLite 4.5 y comprobar indices, Search y replay
  exacto del sufijo de outbox; verificar su SHA-256 antes y despues.
- exportar y revisar el catálogo de compatibilidad vigente con
  `python scripts/update_compat_snapshots.py`. La salida actual se escribe
  bajo `dist/compat-catalog-current/`; los fixtures `compat_catalog_snapshot`
  conservan la evidencia histórica del protocolo anterior y no se regeneran.
  Comparar JSON/Markdown actuales con `tests/snapshots/compat-current/` y
  ejecutar sus deltas estructurados contra las expectativas históricas.
- esperar a que el workflow `ci.yml` del push a `main` termine en verde para
  el SHA que se va a etiquetar. Esa ejecución compara dos builds, valida el
  wheel instalado, prueba el sdist y ejecuta el diferencial con MongoDB real.
  Conserva `release-distributions` y `release-distribution-manifest` siete días.
- crear el tag sobre ese mismo commit. La CI del tag recupera ambas descargas
  de la misma ejecución de `main`, comprueba la versión de la etiqueta, del
  código y de ambos paquetes, y verifica sus SHA-256. El resumen del trabajo
  enlaza la ejecución de origen y muestra los hashes para la revisión.
- aprobar el entorno `pypi` cuando termine esa verificación. El trabajo de
  publicación descarga por ID la copia inmutable verificada y vuelve a comprobar
  los hashes. Si el tag llega antes de que termine la CI de `main`, reintentar el
  trabajo fallido del tag cuando esa CI esté verde. Si los artefactos de origen
  han caducado, volver a ejecutar todos los trabajos de la CI de `main` del
  mismo SHA antes del reintento.
- antes de crear una etiqueta, comprobar en PyPI que el Trusted Publisher del
  proyecto coincide exactamente con owner, repositorio, workflow y environment
  declarados por el [job de publicación](../.github/workflows/ci.yml). Para este proyecto
  son `menudoproblema`, `mongoeco`, `ci.yml` y `pypi`. El environment de GitHub no registra
  por si mismo el publisher en PyPI.
- aplicar `requirements/ci-constraints.txt` solo a la instalacion del repo y
  del tooling. Los smokes de wheel/sdist deben resolver dependencias en un
  entorno limpio sin heredar constraints internas de CI.

## 3. Validacion funcional

- ejecutar `python -m pytest -q` en los Python de la
  [CI](../.github/workflows/ci.yml) contra el wheel candidato instalado, con
  `MONGOECO_TEST_INSTALLED_ARTIFACT=1` para exigir que se importe desde
  `site-packages`;
- comprobar que las versiones oficiales de Python coinciden con los
  clasificadores, la matriz obligatoria de CI y la
  [política de soporte](python-support.md); Python 3.13 se mantiene hasta
  octubre de 2028, incluido ese mes;
- ejecutar `python -m unittest discover -s tests -p 'test*.py'`;
- ejecutar el corpus K01–K20 del [kit pytest](pytest.md) contra el wheel,
  con ambos motores, clientes nativos sync/async y workers 2/4; verificar
  también las doce celdas de `pytest-kit` definidas en la
  [CI](../.github/workflows/ci.yml). Usar los pins y los extremos de SDK de
  ese job, incluido el mínimo soportado;
- comprobar el diagnóstico de configuración en el resumen normal, con `-q` y
  una sola vez con xdist; los perfiles inválidos deben conservar los resultados
  originales y la generación del informe no debe abrir recursos;
- contrastar las [escrituras no confirmadas](unacknowledged-writes.md) con MongoDB
  real en sync/async y Memory/SQLite: errores, efectos parciales, contadores y
  reutilización del mismo socket, incluidos los controles raw de `moreToCome`; verificar también el
  [preflight de lotes y write concern](write-command-preflight.md), sus errores
  de forma antes de efectos y los deltas de dialecto;
- ejecutar `python scripts/smoke_installed_wheel.py --pytest-kit` para
  comprobar la resolución limpia del nuevo extra;
- ejecutar el canario consumidor anónimo contra ese mismo wheel sin cambiar
  aserciones ni lógica, y revisar que fuentes, logs y distribuciones no
  incorporan identidades de consumidores;
- ejecutar los property tests con los perfiles `ci` y `deep`, conservando el
  ejemplo reducido si Hypothesis encuentra una divergencia;
- medir la cobertura en Python 3.14 con el wheel instalado y la
  configuración del backend opcional PCRE2 que usa el job `test` de
  [CI](../.github/workflows/ci.yml). Conservar el informe JSON:

  ```sh
  MONGOECO_TEST_INSTALLED_ARTIFACT=1 python -m pytest --cov=mongoeco \
    --cov-report=term --cov-report=json:coverage.json -q -n 2 -ra
  ```

  El gate de CI exige `num_statements > 0` y
  `covered_lines * 100 >= num_statements * 99` con los enteros de
  `coverage.json`. `precision = 2` y `fail_under = 99.00` en
  `[tool.coverage.report]` no sustituyen esa comparación exacta;
- derivar la ultima etiqueta con `git describe --tags --abbrev=0
  --match 'v[0-9]*' HEAD^`, pasarla a `check_lint_ratchet.py` y resolver
  cualquier diagnostico Ruff nuevo en los ficheros modificados;
- no ampliar `scripts/ruff_ratchet_baseline.json`; reducirla cuando se corrija
  deuda conocida y reiniciar su referencia despues de etiquetar la release;
- ejecutar la [matriz aislada de PyMongo](../scripts/run_pymongo_profile_matrix.py)
  con sus versiones por defecto, igual que CI. Comparar el resumen con el
  fixture versionado y revisar los deltas antes de actualizarlo:

  ```sh
  profile_dir="$(mktemp -d)"
  python scripts/run_pymongo_profile_matrix.py --root "$profile_dir/envs" \
    --output "$profile_dir/raw.json" --summary-output "$profile_dir/summary.json" &&
    diff -u tests/fixtures/pymongo_profile_matrix.json "$profile_dir/summary.json"
  ```
- verificar conversiones BSON numéricas equivalentes de `_id` por replacement
  y pipeline, incluidos contadores, no-op posterior, error 66 clásico y parcialidad
  de update_many/bulk; comprobar rollback, snapshots, índices, Search, TTL,
  publicación y reapertura de archivos SQLite anteriores. Ver [evidencia](id-bson-conversion.md).
- verificar el corpus de filtros `q` obligatorios y unicidad numérica de `_id`
  en helpers/raw/wire, con códigos, contadores y efectos parciales; abrir copias
  de la fixture SQLite previa al arreglo y de la fixture 4.5, conservando claves
  físicas, esquema, índices y outbox. Ver [criterios y evidencia](write-query-and-numeric-identity.md).
- ejecutar las suites de paridad real MongoDB 7.0, 8.0 y 9.0 cuando haya servicios
  disponibles; para valores temporales, comprobar invariantes y no timestamps
  exactos. Ningun caso puede salir de `REAL_CAPTURE_PENDING_CASES` sin golden
  capturado de un servidor real.
- para 4.7, no recomendar publicacion si los 25 casos por version no se han
  ejecutado contra servidores reales; el listado y workflow verdes no
  sustituyen ese gate.
- para el soporte 9.0/4.18, exigir los 29 casos por versión sin omisiones y
  verificar las capturas de deltas y su hash de corpus; una conexión fallida
  o FCV incorrecta debe producir fallo del gate.
- recapturar los 72 casos de revisión en cada versión usando
  `capture_differential_replay_golden.py --case-set review-improvements`, con
  `--output` temporal y `--check` sobre la fixture real correspondiente.
  Para 4.9.0, recapturar también los corpus `semantic-guarantees` e
  `index-guarantees` con `--check` y los deltas originales. Cada corpus debe
  conservar su hash, runtime y FCV y tener consumidores efectivos.
  Consultar la matriz vigente de [cobertura efectiva de capturas](../tests/fixtures/capture_coverage/semantic_and_index_guarantees.json)
  antes de atribuir paridad a una captura almacenada.
- aislar `TMPDIR` por proceso al ejecutar suites completas en paralelo:
  sus pruebas de limpieza comparan los temporales anteriores y posteriores.

## 4. Benchmarks y rendimiento

- correr una matriz corta del harness sobre lectura, agregacion, `search` y
  `vectorSearch`;
- guardar resultados locales bajo `benchmarks/reports/`;
- revisar si hay regresiones claras antes de etiquetar una release.
- para cualquier regla nueva de pushdown SQLite, conservar baseline y
  candidato, demostrar paridad Memory/SQLite y sync/async, y rechazar la regla
  si no aporta una mejora material repetible;
- ejecutar `mongoeco.conformance` para Memory, SQLite y cualquier engine
  externo soportado, conservar el informe
  `mongoeco-conformance-report/v1` y exigir cero estados `failed` o `error`.

Comandos base:

```bash
python -m benchmarks.report \
  --engine all \
  --size 1000 \
  --warmup 1 \
  --repetitions 5 \
  --output-json benchmarks/reports/pre-release-1000.json \
  --output-markdown benchmarks/reports/pre-release-1000.md

python -m benchmarks.run \
  --engine memory-sync \
  --size 1000 \
  --warmup 0 \
  --repetitions 1 \
  --workload search_diagnostics \
  --workload vector_search_diagnostics \
  --format json

python -m benchmarks.run \
  --engine sqlite-sync \
  --size 1000 \
  --warmup 0 \
  --repetitions 1 \
  --workload search_diagnostics \
  --workload vector_search_diagnostics \
  --format json

python -m benchmarks.report \
  --engine all \
  --size 100000 \
  --warmup 1 \
  --repetitions 5 \
  --workload aggregation_spill_diagnostics \
  --output-json benchmarks/reports/pre-release-spill-100000.json \
  --output-markdown benchmarks/reports/pre-release-spill-100000.md
```

El JSON debe usar `mongoeco-benchmark-report/v2`. Una comparacion acreditada
se ejecuta con `--baseline-json` y un umbral calibrado mediante
`--max-wall-regression-percent`; el comando rechaza escenarios ausentes y
artefactos con dataset, harness, engines o entorno incompatibles. Un informe
historico sin schema se conserva como referencia, no como gate porcentual. El
pico RSS se muestrea durante la operacion y el informe declara su resolucion;
no se infiere de dos lecturas al inicio y al final.
El diagnostico de spill debe usar un `--size` estrictamente mayor que el umbral
configurado (10.000 en los adapters propios por defecto); el caso de baja
cardinalidad acredita que una entrada grande no activa I/O y el de alta
cardinalidad acredita el camino particionado y la entrega de la primera fila.

## 5. Decision final

- solo entonces decidir si compensa:
  - cortar version;
  - etiquetar;
  - publicar;
  - o seguir acumulando producto sin release.

Tras publicar, comprueba los SHA-256 del wheel y del sdist descargados de PyPI
contra el manifiesto de la ejecución de `main` utilizada por el tag. Registra el
commit, ambas ejecuciones, los hashes y los enlaces a PyPI y GitHub Release
en la nota de la versión. [Ejemplo de 6.0.0](release-6.0.0.md#evidencia-de-publicación)
