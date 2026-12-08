# Reproducir la medición

El proceso usa Python 3.14.5, SQLite 3.53.4 y las dependencias de desarrollo de MongoEco. Los tres archivos de SQLite reciben el mismo contenido lógico de 8.000 documentos, con 80 sin `sparse`, 1 con el texto `needle` y un índice Search sobre `text`. Cada versión crea el archivo en su propio formato. Las copias de ese archivo permiten que un borrado o el primer acceso a FTS de un caso no preparen el caso siguiente.

Desde el checkout que contiene las recetas, en bash, con el entorno de Python activado:

```bash
repo=$(git rev-parse --show-toplevel)
recipes="$repo/benchmarks/pretag_6_0"
scratch=$(mktemp -d)
python_bin=$(command -v python)
cd "$scratch"
for pair in 'v52 28c317a0' 'base60 51556e61' 'enmienda 138827b2'; do
    read -r label commit <<< "$pair"
    mkdir "$label"
    git -C "$repo" archive "$commit" src | tar -xf - -C "$label"
done
for trial in 1 2 3 4 5 6 7; do
    case $((trial % 3)) in
        1) order=(v52 base60 enmienda) ;;
        2) order=(base60 enmienda v52) ;;
        0) order=(enmienda v52 base60) ;;
    esac
    for label in "${order[@]}"; do
        PYTHONPATH="$scratch/$label/src" "$python_bin" "$recipes/sqlite_pre_release.py" \
            sample "$label" "$trial" > "$label-$trial.jsonl"
        PYTHONPATH="$scratch/$label/src" "$python_bin" "$recipes/sqlite_controls.py" \
            "$label" "$trial" > "controls-$label-$trial.csv"
    done
done
PYTHONPATH="$scratch/enmienda/src" "$python_bin" "$recipes/sqlite_pre_release.py" \
    summarize ./*.jsonl > measurements.csv
awk 'FNR == 1 && NR != 1 {next} {print}' controls-*.csv > controls.csv
```

## Visitas de bucles

Esta pasada adicional usa la misma versión y el mismo identificador de código fuente de SQLite que las series temporales. La biblioteca compilada activa `SQLITE_ENABLE_STMT_SCANSTATUS`; el binario ordinario no incluía esa opción. Se validó en una tabla de cuatro filas que consultar un valor sin índice devuelve una fila y registra cuatro visitas. La receta comprueba también la biblioteca cargada contando dos filas de control. Cada archivo se prepara antes de iniciar los contadores.

En macOS, en el directorio temporal anterior, con un compilador C:

```bash
curl -fLO https://www.sqlite.org/2026/sqlite-autoconf-3530400.tar.gz
echo '0e9483900e92cd5de8fd48d16bf9200145a61f7fd5be542a5ac81d8a9516eb9c  sqlite-autoconf-3530400.tar.gz' | shasum -a 256 -c -
tar -xf sqlite-autoconf-3530400.tar.gz sqlite-autoconf-3530400/sqlite3.c sqlite-autoconf-3530400/sqlite3.h
mkdir scanstatus
"$python_bin" - "$recipes/sqlite_visits.c" <<'PY'
import sqlite3
import subprocess
import sys
from pathlib import Path

src = Path("sqlite-autoconf-3530400")
with sqlite3.connect(":memory:") as conn:
    options = [row[0] for row in conn.execute("PRAGMA compile_options")]
flags = ["-DSQLITE_" + opt for opt in options if opt.startswith(
    ("ENABLE_", "MAX_", "DEFAULT_", "THREADSAFE=", "TEMP_STORE=", "USE_URI")
)]
subprocess.run(["cc", "-dynamiclib", "-O2", "-DSQLITE_ENABLE_STMT_SCANSTATUS",
                *flags, "-I", src, src / "sqlite3.c", sys.argv[1],
                "-o", "scanstatus/libsqlite3.dylib"], check=True)
PY
for label in v52 base60 enmienda; do
    DYLD_LIBRARY_PATH="$scratch/scanstatus" PYTHONPATH="$scratch/$label/src" \
        "$python_bin" "$recipes/sqlite_visits.py" "$label" \
        "$scratch/scanstatus/libsqlite3.dylib" > "visit-$label.csv"
done
awk 'FNR == 1 && NR != 1 {next} {print}' visit-*.csv > visits.csv
```

`SQLITE_SCANSTAT_NVISIT` registra las entradas recorridas por cada bucle. `document_loop_visits` suma las del objeto `documents` y sus índices automáticos. `all_loop_visits` suma también estructuras auxiliares, bucles de subconsultas y tablas virtuales. Una fila puede contribuir varias veces si hay varias sentencias o recorridos. Estos contadores cubren los bucles que expone SQLite. Las páginas leídas o escritas requerirían instrumentación de E/S.

## Índice ANN con expiración

Para repetir el caso que motivó el ajuste final del índice vectorial, ejecutar [la receta ANN/TTL](sqlite_vector_ttl.py) tres veces por revisión en procesos limpios. El orden de los seis procesos y cada número de filas entregado al constructor del índice están en [la serie](vector_ttl.csv). La primera consulta se cuenta por separado; mediana y p95 se calculan sobre las siete siguientes.

```bash
for commit in db585dce 5cb17df4; do
    mkdir "$commit"
    git -C "$repo" archive "$commit" src | tar -xf - -C "$commit"
done
for commit in db585dce 5cb17df4 5cb17df4 db585dce db585dce 5cb17df4; do
    PYTHONPATH="$scratch/$commit/src" "$python_bin" "$recipes/sqlite_vector_ttl.py"
done
```

Para repetir únicamente las dos diferencias temporales investigadas, correr los selectores `in_400_missing` y `replace_id_7` con las dos revisiones de 6.0 en procesos sucesivos. La opción `--case` acepta ambos nombres en una sola invocación.

```bash
for trial in 1 2 3 4 5 6 7; do
    if (( trial % 2 )); then order=(base60 enmienda); else order=(enmienda base60); fi
    for label in "${order[@]}"; do
        PYTHONPATH="$scratch/$label/src" "$python_bin" "$recipes/sqlite_pre_release.py" \
            sample "$label" "$trial" --case in_400_missing --case replace_id_7 \
            > "focus-$label-$trial.jsonl"
    done
done
PYTHONPATH="$scratch/enmienda/src" "$python_bin" "$recipes/sqlite_pre_release.py" \
    summarize --case in_400_missing --case replace_id_7 focus-*.jsonl > focus.csv
```
