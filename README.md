# Práctica Streaming en Spark y Streaming Facturas

**Regina Zoé García Trejo** - IDIA 222 - Universidad Politécnica de Querétaro

## Descripción

Práctica de **Spark Structured Streaming** con PySpark, en un solo notebook y un solo PDF
con los ejercicios de las dos páginas de la guía.

**Parte 1: Streaming.** Cubre:

- La herramienta netcat (`nc`) para simular fuentes de datos por socket.
- El Caso 1, "Hola Spark Streaming": un conteo de palabras en tiempo real.
- Las fuentes de datos: fichero, socket, rate, tabla y Kafka.
- Los sinks: fichero, consola, memoria, foreachBatch y Kafka.
- Los modos de salida.
- Las transformaciones con y sin estado.
- Los triggers.

Incluye la resolución de dos ejercicios de la guía: "compara los modos de salida" y
"Triggers".

**Parte 2: Streaming Facturas.** Procesa archivos JSON de facturas de sucursales y genera una
fila por cada línea de artículo (`InvoiceLineItems`):

- Primero en versión batch (`read`/`write`).
- Después en streaming (`readStream`/`writeStream`), con `maxFilesPerTrigger`, `cleanSource`,
  checkpoint y trigger.
- Incluye monitorización y tolerancia a fallos.

Resuelve los ejercicios "adapta el programa para el procesamiento en tiempo real" y
"Checkpoint: Tolerancia a fallos". Este último tiene una respuesta razonada y una demostración
de reinicio con y sin checkpoint.

Todo se ejecuta en modo local (`local[2]`) dentro del notebook, sin quedarse bloqueado:
- `nc` y un servidor socket en Python se arrancan en segundo plano.
- Las consultas se detienen con `query.stop()`.

## Estructura de archivos

```
.
├── practica_streaming.ipynb    Notebook resuelto y ejecutado (con salidas)
├── practica_streaming.pdf      Notebook exportado a PDF
├── caso1_wordcount.py          Caso 1 para ejecutarlo a mano con dos terminales
├── enviar_palabra.py           Script de la guía: envía palabras a nc con pausas aleatorias
├── INSTRUCCIONES_CAPTURAS.txt  Pasos detallados para correr el Caso 1 y tomar capturas
├── requirements.txt            Versiones de los paquetes usados
├── invoices/
│   └── invoices.zip            Dataset de facturas (Invoice-set1/2/3.json)
└── README.md
```

Al ejecutar el notebook se generan varias carpetas que no están en el repositorio, porque el
notebook las borra y las vuelve a crear en cada ejecución:

- Parte 1: `entrada/`, `salida/`, `checkpoints/` y `conf/`.
- Parte 2, a partir del zip, la estructura de la guía:

```
invoices/
├── DATOS_TMP/   (Invoice-set2.json, Invoice-set3.json)
├── ENTRADA/     (Invoice-set1.json)
└── SALIDA/
```

  También genera `salidatmp.json`, `chk-point-dir`, `ARCHIVO/` y `ENTRADA_TOLERANCIA/`.

## Instalación

Requisitos:

- Java 17: `sudo apt install openjdk-17-jdk`
- Python 3
- netcat con soporte para `-lk`. Ubuntu ya trae la variante OpenBSD; si falta, se instala con
  `sudo apt install netcat-openbsd`.

```bash
python3 -m venv .venv
.venv/bin/pip install pyspark jupyter
# o bien, con las versiones exactas usadas:
.venv/bin/pip install -r requirements.txt
```

Ejecutar el notebook completo y exportarlo a PDF:

```bash
.venv/bin/jupyter nbconvert --to notebook --execute --inplace \
    --ExecutePreprocessor.timeout=600 practica_streaming.ipynb
.venv/bin/jupyter nbconvert --to webpdf --allow-chromium-download practica_streaming.ipynb
```

## Caso 1 con dos terminales

**Terminal 1**: servidor de datos.

```bash
nc -lk 9999
```

**Terminal 2**: aplicación de Spark Streaming.

```bash
.venv/bin/python caso1_wordcount.py
```

Cuando en la terminal 2 aparece el `Batch: 0` vacío, escribe frases en la terminal 1 y pulsa
Enter después de cada una, por ejemplo `hola spark streaming` y luego `hola mundo`. En la
terminal 2 aparece un micro-batch por frase. Como el modo de salida es `complete`, cada
batch muestra la tabla completa con los conteos acumulados (`hola` pasa a 2). Para terminar,
pulsa Ctrl+C en ambas terminales. Hay más detalles en `INSTRUCCIONES_CAPTURAS.txt`.

## Resumen de resultados

**Modos de salida** (frases "Esta es la primera frase" y "Enviamos segunda linea primera"):

- `complete`: el segundo batch muestra las 8 palabras.
- `update`: el segundo batch muestra solo las 4 que cambiaron (`primera` pasa a 2, más
  `Enviamos`, `segunda` y `linea`).
- `append` con agregación: lanza `AnalysisException` porque no hay watermark.
- Sin agregación, `append` funciona y `complete` falla.

**Triggers:**

| Trigger | Resultado |
|---|---|
| Sin trigger | Un micro-batch por frase (4 batches con datos) |
| `processingTime="10 seconds"` | Las 4 frases juntas en 1 batch |
| `processingTime="1 minute"` (ejercicio de la guía) | El resultado aparece hasta el segundo 00 del minuto siguiente, agrupando las frases |
| `once` | 1 batch y la consulta termina sola |
| `availableNow` | 3 batches (uno por fichero con `maxFilesPerTrigger=1`) y la consulta termina sola |
| `continuous` | Sin micro-batches; no admite `explode` ni agregaciones |

**Operaciones no soportadas sobre streams:**

- `show()`, `count()`, `collect()` y `sort()` sin agregación lanzan `AnalysisException`.
- En Spark 4.3, `limit`, `distinct` y `cube` sí funcionan (como operaciones con estado), a
  diferencia de lo que indica la guía, que se basa en versiones anteriores.

**Parte 2: Streaming Facturas**

| | Invoice-set1 | Invoice-set2 | Invoice-set3 | Total |
|---|---|---|---|---|
| Facturas | 500 | 500 | 590 | 1590 |
| Filas (una por artículo) | 1249 | 1257 | 1484 | 3990 |

- **Versión streaming:**
  - Modo `append`, `maxFilesPerTrigger=1` y trigger de 10 s para la demostración (5 minutos en
    producción).
  - Al mover `Invoice-set2` y `Invoice-set3` a `ENTRADA` con la consulta corriendo, cada
    archivo generó su propio micro-batch.
  - La salida llegó a 3990 filas, igual que la versión batch.
  - `cleanSource=archive` movió a `ARCHIVO/` los archivos procesados; el último se queda en
    `ENTRADA` hasta el siguiente batch.
- **Monitorización:** `explain(True)`, `recentProgress` y `lastProgress` (`numInputRows` y
  `durationMs`), además de la pestaña *Structured Streaming* de la Spark UI.
- **Tolerancia a fallos:**
  - Al reiniciar con el **mismo checkpoint**, se leen 0 facturas repetidas, después solo el
    archivo nuevo, y la salida queda igual que en batch (*exactly once*).
  - Al **borrar el checkpoint**, Spark empieza desde cero. En la misma salida, el sink de
    ficheros descarta los batches con número repetido (`_spark_metadata`); en una salida nueva
    reprocesa las 1590 facturas.
- **Con un socket (`nc`) no se puede garantizar exactly-once**, porque no permite volver a leer
  los datos de un micro-batch incompleto.

**Entorno:** PySpark 4.3.0, OpenJDK 17, Python 3.13, Ubuntu.

## Referencias

Apache Software Foundation. (s.f.). *Structured Streaming programming guide*. Apache Spark.
https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html

Armbrust, M., Das, T., Torres, J., Yavuz, B., Zhu, S., Xin, R., Ghodsi, A., Stoica, I., &
Zaharia, M. (2018). Structured streaming: A declarative API for real-time applications in
Apache Spark. En *Proceedings of the 2018 International Conference on Management of Data
(SIGMOD '18)* (pp. 601–613). Association for Computing Machinery.
https://doi.org/10.1145/3183713.3190664

josepgarcia. (s.f.). *invoices.zip* [Conjunto de datos]. En *datos* [Repositorio de GitHub].
https://github.com/josepgarcia/datos/raw/main/invoices/invoices.zip

Medrano, A. (s.f.). *Streaming en Spark*. IABD.
https://aitor-medrano.github.io/iabd/spark/streaming.html
