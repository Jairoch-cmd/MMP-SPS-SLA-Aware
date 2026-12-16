# MMP-SPS / SLA-aware model selection — Apache Storm 2.8.0

Proyecto de Sistemas de Procesamiento para Big Data (Universidad Diego Portales).
Extensión experimental independiente del criterio de selección del artículo
Wladdimiro et al., "A Multi-Model Predictive Framework for Adaptive Resource
Management in Stream Processing Systems", DOI 10.1016/j.future.2026.108461.
Repositorio citado por el artículo: https://github.com/dwladdimiroc/adaptive-sps-storm

## Estado verificado

Código Java compilado con módulos de JDK 21, usando los JAR oficiales de
Apache Storm 2.8.0. El piloto ejecuta Storm realmente mediante LocalCluster.
Se usa un solo operador de procesamiento, con spout y 12 bolts disponibles.
La política cambia el conjunto de tareas al que el spout emite tuplas mediante
direct grouping. Las tareas previamente activas terminan eventos pendientes.
**No** es rebalanceo físico ni reducción de workers o máquinas. Los
"replica-seconds" son de asignación lógica, no consumo de CPU ni ahorro
monetario. No es una reproducción exacta del framework de los autores.

## Instalación en Windows / Linux

1. Instalar Java JDK 21 y Python 3.12. Verificar `java -version` y
   `python --version`. En Windows ejecutar en PowerShell. Se recomienda
   WSL2/Linux si Storm local tiene problemas con permisos o enlaces simbólicos.
2. Descargar y extraer Apache Storm 2.8.0:
   https://archive.apache.org/dist/storm/apache-storm-2.8.0/apache-storm-2.8.0.tar.gz
   Checksum oficial SHA-512:
   `dc5e71f715244dd8d92c4a3b8529c275ebf020ad2d617be0111745a0bce1ad98a344caebfda3cb71a25d0ed68e744736a540f69a7657091a8997cc13f0298657`.
   Coincidió con la descarga usada para este piloto.
3. En la raíz de este proyecto:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install -r requirements.txt
   python run_storm.py --storm-home "C:\apache-storm-2.8.0" --output storm_run_01
   ```
   Linux/WSL:
   ```bash
   python -m venv .venv
   source .venv/bin/activate
   python -m pip install -r requirements.txt
   python run_storm.py --storm-home /path/apache-storm-2.8.0 --output storm_run_01
   ```
   El script compila el Java con las dependencias del release, inicia el
   predictor Python local, corre las políticas una por una y genera CSV
   comparativo. No requiere instalar Maven, Docker, Redis ni un cluster remoto.
   No usar la misma carpeta de salida para dos ejecuciones.
   Storm LocalCluster inicia ZooKeeper y otros componentes internos; puertos
   locales deben estar libres. El predictor usa 127.0.0.1:15000.

## Topología y control

- **Source (spout):** reproduce cuentas de eventos por segundo en forma
  uniformemente espaciada. Cada tupla lleva id, segundo, instante previsto
  de llegada y tiempo de emisión. El backlog externo a Storm se conserva.
- **Selector HTTP:** `/rmse`, `/asymmetric`, `/sla_cost`. Recibe solo
  las últimas 60 observaciones ya conocidas: 30 para entrenar los modelos,
  30 de errores históricos. Devuelve las 10 predicciones siguientes. El
  spout solicita nueva predicción cada 10 s y planifica cada 5 s. El HTTP
  se ejecuta sincrónicamente en el hilo del spout y el retraso se mide.
- **Predictores:** nueve familias (Basic, LR, FFT, ANN, RF, Bayesian, SGD,
  Ridge, SVM), implementadas de manera independiente. El modelo se
  selecciona según el error de pronósticos históricos reconstruidos sin
  valores futuros. Semilla de modelos = 101 en todos los pilotos.
- **Plan:** ceil((sum(demanda pronosticada)*(1+reserva)+backlog)/(capacidad*
  duración de la ventana)); 1 a 12 tareas lógicas. Backlog incluye tuplas
  emitidas sin ACK (in-flight también) y llegadas aún no despachadas. Por
  tanto, es un proxy de la cola, no la métrica exacta de Storm.
- **Execute:** el spout emite por direct grouping en round robin a los
  primeros r task IDs. Las réplicas dejan de recibir nuevas tuplas al
  reducir r, pero las pendientes pueden seguir procesándose.
- **Bolts:** tiempo de servicio controlado de 10 ms/evento (espera
  artificial, no una aplicación intensiva en CPU). Capacidad teórica de
  100 eventos/s por réplica; el costo real de Storm puede ser mayor.
  Al terminar registra la tupla y hace ACK. El spout no reintenta los
  eventos fallidos para evitar cambiar el workload.
- **Instrumentación:** cada evento tiene tiempos monotónicos del mismo JVM
  LocalCluster. No se debe reutilizar System.nanoTime() para medir latencia
  entre hosts distintos. SLA de 1000 ms desde instante previsto de llegada
  hasta finalización del bolt. También se registra latencia desde emisión
  hasta finalización, retraso de fuente y ACK. Eventos no completados se
  cuentan como incumplimientos, no se ignoran.

## Piloto incluido

- Carga sintética burst, semilla 101, 1200 muestras disponibles. Se usan
  las primeras 60 como historial; los segundos 60–89 del trazado constituyen
  la evaluación de 30 s. Se inicia con cola cero. Mismo input para cada
  política, configuración de 12 bolts disponibles, 10 ms de servicio.
- Se comparan RMSE, Asym4 (alpha=4) y RMSE + 10% margen fijo.
  Cada variante se ejecuta en una nueva topología local, secuencialmente.
- El benchmark completo debe tener más duración, cargas y repeticiones.
  Los números del piloto no constituyen evidencia estadística definitiva.
- Versiones probadas: JDK 21.0.13, Apache Storm 2.8.0, Python 3.12.16.
- El smoke test inicial comprobó ACK de 20195/20195, pero no todos los
  buffers del registro por evento se vaciaron en el cierre de Storm. Se
  corrigió haciendo flush de cada evento y se repitió antes de comparar.
  No se usa la corrida de smoke test para calcular las métricas de comparación.
- Java 21 en este entorno puede dejar hilos no daemon tras cerrar
  LocalCluster; la clase ahora termina con System.exit(0) después de
  confirmar el cierre del cluster. El primer RMSE comparativo tuvo logs
  completos, aunque se terminó manualmente el proceso tras observar FINISHED;
  la modificación posterior solo cambia la salida del JVM después del cierre.

## Campaña más completa

Generar otra carga sintética:
```bash
python generate_trace.py --kind periodic_burst --seed 202 --output data/periodic_202.csv
python run_storm.py --storm-home /path/apache-storm-2.8.0 --trace data/periodic_202.csv --seconds 300 --output periodic_202 --policies RMSE Asym2 Asym4 Asym8 SLA_cost RMSE_reserve10
```
Ajustar la cantidad de segundos a la longitud disponible menos los 60 de
historia. Para el trabajo final se recomienda usar distintas semillas de
cargas sintéticas y trazas reales, mínimo 3–5 corridas por estrategia y
carga, preferiblemente 1140 s de evaluación para cubrir las 1200 muestras
disponibles incluyendo calentamiento; confirmar duración requerida por
profesor. Alternar el orden de ejecución entre repetición.

Comparar latencia p95/p99, porcentaje de SLA incumplido, número promedio
de réplicas lógicas, throughput y backlog. Utilizar estimación de diferencias
pareadas bajo el mismo workload y reportar dispersión y limitaciones. No
presentar como evidencia de ahorro físico de CPU.

## Datos reales alternativos

Se incluyen las primeras 1200 muestras de dos series públicas de menciones
en Twitter del Numenta Anomaly Benchmark (NAB), licencia MIT en
data/NAB_LICENSE.txt. Fuente: https://github.com/numenta/NAB/tree/master/data/realTweets.
AAPL y GOOG, del 26/02/2015 al 03/03/2015, son bins originales de 5 minutos
que se reproducen a razón de un bin por segundo (300x). No son los datasets
COVID/DNS del paper y el tiempo medido corresponde al replay, no al tráfico
original. Ajustar --service-ms 40 para una capacidad nominal de 25 eventos/s
si se usan estas trazas. No se ejecutaron estas trazas sobre Storm en el
piloto; sí son ejecutables con el script y ya se utilizaron en la simulación
anterior.

## Archivos de resultados

En storm_runs/<policy>/:
- config.txt, offered.csv: configuración y entrada efectiva
- decisions.csv: decisión cada 5 s; predictor, predicción, backlog, réplicas
  lógicas, tiempo de API y flag de fallback
- ticks.csv: contadores observables; acks.csv: confirmación/fallo individual
- events-<task_id>.csv: medidas por tupla
- finished.txt: contadores de cierre; metrics.json, summary.csv: KPIs
- storm.log: evidencia de ejecución de Apache Storm
- comparison.csv en el directorio de campaña: comparación

`python summarize_storm.py storm_runs/RMSE storm_runs/Asym4 storm_runs/RMSE_reserve10 --output storm_runs/comparison.csv`
recalcula los KPIs. Si logs_complete es false o fallback_forecasts > 0, no
usar la ejecución para afirmar mejoras del selector sin investigar el fallo.

## Fuentes oficiales API

- https://storm.apache.org/releases/2.8.0/Concepts.html (direct grouping)
- https://storm.apache.org/releases/2.8.0/Understanding-the-parallelism-of-a-Storm-topology.html (paralelismo y rebalanceo)
- https://storm.apache.org/releases/2.8.0/ (documentación release)
