# Asym-4 frente a RMSE en Apache Storm

## Diseño y auditoría

La selección exploratoria utilizó 101 y 202. La confirmación fijó siete políticas y cinco semillas nuevas antes de observar sus resultados. Se ejecutaron secuencialmente 35 topologías LocalCluster 2.8.0 con orden aleatorio reproducible dentro de cada semilla. No se cambiaron los modelos, los parámetros ni el generador de la campaña inicial salvo las semillas de tráfico. El estimador conserva semilla 101 en todos los casos. La unidad experimental es una corrida de 40 s y la unidad de comparación es el par de corridas de la misma semilla. Las medias dan el mismo peso a cada semilla.

El archivo [de auditoría](analysis/paired.csv) desglosa las 14 ejecuciones de selección. Las siete políticas procesaron 20.568 eventos cada una en 101 y 20.833 en 202. En ambas etapas se cotejaron ofertas, identificadores únicos, orden temporal de ACK, ausencia de fallos, duplicados y predicciones de respaldo, modelo elegido, sumas previstas, destinos activos y métricas guardadas. El reloj monotónico de Java es común al proceso local. El spout espera 3 s antes de emitir. No se descartan eventos medidos como calentamiento. Se precarga una historia sintética de 60 s a media 350, sin procesarla en Storm. La cola parte vacía. Se incluye la primera petición HTTP que bloquea la emisión.

Se reproduce una sola carga Poisson por semilla. Cada tramo dura 10 s. La tasa media es 350 en el estable, 350 + 180 sen(2πt/5) en el periódico, 350 con ráfaga de 1.080 en los segundos 22 a 24 inclusive y 800 en el escalón. Hay cuatro decisiones de pronóstico y ocho de planificación. Los patrones van siempre en ese orden y comparten residuos y cola. Cada tramo tiene un único pronóstico. La comparación pareada es válida para esta secuencia, pero el efecto del patrón se confunde con posición y arrastre. No son cuatro ensayos independientes.

## Causalidad y métricas

En t = 0, 10, 20 y 30 se envía el intervalo [t−60,t). Se reconstruyen tres bloques históricos de 10 s, ajustando cada predictor sobre los 30 s inmediatamente anteriores al bloque. El modelo seleccionado se reajusta en [t−30,t). El spout conoce la traza para programar llegadas, pero el selector recibe solo oferta ya transcurrida. La revisión del código y la reconstrucción desde prefijos no mostraron fuga de datos. La reconstrucción usa el mismo código del predictor y contrasta las sumas de 5 s almacenadas, no una segunda implementación independiente.

Con e = y − ŷ, se minimiza Aα = √media[(1 + (α−1)·1{e>0})e²] en el historial. RMSE usa α=1, las alternativas usan 2, 4 y 8. Para evaluar se calcula RMSE = √media(e²) y MAE = media(|e|). under y over son medias de max(e,0) y max(−e,0) sobre todos los segundos, en eventos/s. Suman MAE. Las columnas con sufijo pct dan frecuencias estrictas. La reserva del 10 % se aplica al dimensionar y conserva el pronóstico RMSE. Adaptive incorpora su margen en ŷ. Ver [métodos complementarios](EXPERIMENTO.md).

Cada 5 s se habilitan r = limitar a [1,12] el techo de (pendientes + (1 + reserva)·Σŷ)/500. Hay un worker y 12 ejecutores de servicio de 10 ms nominales durante toda la observación. El gasto lógico es Σ5r, con media Σ5r/T. Las tareas que dejan de recibir tráfico pueden seguir drenando. El costo excluye drenaje y no mide CPU, energía ni máquinas liberadas.

La latencia va desde llegada programada hasta fin del bolt, incluye demora del spout y excluye retorno del ACK. SLA = 100 × (eventos con latencia > 1.000 ms + faltantes)/ofrecidos. Para cada segmento, latencia y SLA siguen la cohorte de llegada incluso durante drenaje. Throughput cuenta terminaciones en el intervalo por segundo, incluso de cohortes previas. Backlog es la media de llegadas acumuladas menos terminaciones acumuladas al cierre de cada segundo. Difiere de los pendientes del controlador que esperan ACK. Los percentiles se calculan por corrida y luego se promedian.

## Archivos y reproducción

Desde mmp_storm, con el entorno descrito en [EXPERIMENTO.md](EXPERIMENTO.md), ejecutar estas órdenes en PowerShell. La primera genera otra campaña en un destino nuevo. La segunda valida los directorios entregados paired y confirmation y regenera tablas y figuras en analysis. No usar -O.

    ../.venv/Scripts/python confirm.py nueva_confirmacion
    ../.venv/Scripts/python validate.py

[Corridas y segmentos](analysis/confirmation.csv) · [Series por segundo](analysis/confirmation_seconds.csv) · [Media, desviación muestral y mediana](analysis/stats.csv) · [Diferencias dentro de semilla](analysis/differences.csv) · [Resumen de diferencias](analysis/delta_stats.csv).

Las figuras se entregan en PDF y PNG a 400 ppp. Los rombos representan medias. La capacidad temporal es nominal y la cola es la media por segundo de observación entre semillas. Los diagramas de caja describen errores por segundo correlacionados. No son muestras independientes.

[1. SLA](analysis/01_sla.pdf) · [2. RMSE](analysis/02_rmse.pdf) · [3. Gasto lógico](analysis/03_cost.pdf) · [4. SLA y costo](analysis/04_tradeoff.pdf) · [5. Evolución](analysis/05_time.pdf) · [6. Errores](analysis/06_errors.pdf)

## Resultados de confirmación

Se verificaron 723758 eventos en las 35 corridas. SLA en %, Δ en puntos porcentuales, latencias en ms y rep_s en réplica-segundos. DE es la desviación estándar muestral del SLA.

| Índice | sla | rmse | mae | rep_s | backlog | DE | mediana | Δ SLA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| RMSE | 35.217 | 265.219 | 170.248 | 221.000 | 699.910 | 2.604 | 36.424 | 0.000 |
| Asym2 | 35.441 | 267.292 | 171.534 | 223.000 | 767.680 | 5.178 | 36.472 | 0.225 |
| Asym4 | 32.232 | 273.961 | 178.086 | 225.000 | 835.925 | 3.981 | 31.111 | -2.985 |
| Asym8 | 32.220 | 275.095 | 178.975 | 225.000 | 835.920 | 3.989 | 31.116 | -2.996 |
| RMSE_reserve10 | 34.364 | 265.219 | 170.248 | 233.000 | 640.280 | 2.146 | 35.035 | -0.852 |
| SLA_cost | 40.003 | 321.353 | 213.455 | 220.000 | 827.955 | 7.822 | 37.053 | 4.786 |
| Adaptive | 37.763 | 301.463 | 195.650 | 219.000 | 852.730 | 9.794 | 31.349 | 2.547 |

| Índice | mean_ms | p95 | p99 | throughput | replicas | under | over |
|---|---:|---:|---:|---:|---:|---:|---:|
| RMSE | 1428.768 | 4808.499 | 5798.839 | 482.925 | 5.525 | 151.064 | 19.184 |
| Asym2 | 1634.336 | 5949.808 | 7141.368 | 479.580 | 5.575 | 152.905 | 18.628 |
| Asym4 | 1802.088 | 7054.880 | 8400.314 | 478.520 | 5.625 | 160.228 | 17.858 |
| Asym8 | 1801.429 | 7050.891 | 8403.394 | 478.595 | 5.625 | 161.267 | 17.708 |
| RMSE_reserve10 | 1295.310 | 4760.486 | 5801.884 | 489.445 | 5.825 | 151.064 | 19.184 |
| SLA_cost | 1879.387 | 6483.575 | 7555.149 | 455.085 | 5.500 | 177.390 | 36.066 |
| Adaptive | 1833.040 | 6174.786 | 7287.608 | 469.615 | 5.475 | 176.596 | 19.054 |

### SLA por semilla, con exploración y confirmación en bloques separados

| Índice | RMSE | Asym2 | Asym4 | Asym8 | RMSE_reserve10 | SLA_cost | Adaptive |
|---|---:|---:|---:|---:|---:|---:|---:|
| 101 | 36.513 | 31.116 | 31.466 | 30.679 | 35.380 | 31.068 | 30.718 |
| 202 | 39.404 | 39.869 | 31.383 | 34.513 | 38.645 | 35.444 | 51.481 |

| Índice | RMSE | Asym2 | Asym4 | Asym8 | RMSE_reserve10 | SLA_cost | Adaptive |
|---|---:|---:|---:|---:|---:|---:|---:|
| 303 | 36.472 | 26.983 | 27.021 | 26.968 | 34.928 | 37.053 | 30.837 |
| 404 | 36.424 | 36.472 | 36.472 | 36.472 | 35.764 | 43.236 | 44.300 |
| 505 | 36.024 | 35.980 | 36.000 | 35.971 | 35.520 | 51.810 | 51.858 |
| 606 | 36.588 | 36.583 | 31.111 | 31.116 | 35.035 | 31.401 | 30.472 |
| 707 | 30.575 | 41.189 | 30.555 | 30.575 | 30.575 | 36.513 | 31.349 |

### Diferencias de Asym-4 respecto a RMSE

| Índice | sla | rep_s | rmse | mean_ms | p95 | backlog |
|---|---:|---:|---:|---:|---:|---:|
| 303 | -9.451 | 15.000 | 40.156 | 1393.937 | 8496.185 | 485.300 |
| 404 | 0.048 | 0.000 | 0.041 | 5.336 | 10.300 | 1.350 |
| 505 | -0.024 | 0.000 | 2.361 | 16.158 | -13.714 | 8.275 |
| 606 | -5.477 | 5.000 | 15.202 | 478.931 | 2829.028 | 197.350 |
| 707 | -0.019 | 0.000 | -14.048 | -27.763 | -89.897 | -12.200 |

### Incumplimiento medio por segmento de llegada (%)

| Índice | estable | periódico | ráfaga | escalón |
|---|---:|---:|---:|---:|
| RMSE | 0.000 | 0.000 | 62.561 | 46.791 |
| Asym2 | 0.000 | 0.000 | 63.494 | 46.687 |
| Asym4 | 0.000 | 0.000 | 64.895 | 37.459 |
| Asym8 | 0.000 | 0.000 | 64.853 | 37.459 |
| RMSE_reserve10 | 0.000 | 0.000 | 61.193 | 45.565 |
| SLA_cost | 0.000 | 0.000 | 63.737 | 58.474 |
| Adaptive | 0.000 | 0.000 | 63.734 | 52.734 |


## Discusión

Asym-4 redujo en promedio 2,985 puntos el incumplimiento (8,48 % relativo), con 4 réplica-segundos más (1,81 %) y RMSE superior en 8,742 eventos/s. La diferencia pareada mediana fue apenas −0,024 puntos. Las dos reducciones grandes ocurrieron con mayor gasto, mientras que los tres pares con gasto igual quedaron a menos de 0,05 puntos. No hay evidencia aquí de una mejora sostenida a consumo lógico igual. Asym-8 tuvo una media 0,011 puntos menor que Asym-4, sin fundamento para declarar superioridad.

La fracción tardía oculta la severidad. Asym-4 tuvo p95 medio de 7,05 s frente a 4,81 s, más cola y menor throughput. Durante la ráfaga aumentó la fracción tardía y en el escalón disminuyó. En 303, a los 20 s el SVM de Asym-4 previó 986 eventos para 5 s y activó dos destinos frente a cuatro con RMSE. A los 25 s acumuló 3.018 pendientes frente a 2.086. A los 30 s ambas políticas pronosticaron lo mismo y la mayor cola de Asym-4 indujo diez destinos frente a ocho. Esto es compatible con demoras concentradas en tareas sobrecargadas y más capacidad posterior para nuevas llegadas. El diseño no separa causalmente los efectos de pronóstico, cola y enrutamiento.

La reserva fija registró menor latencia media y mayor throughput con 233 réplica-segundos. Adaptive y SLA-Cost empeoraron el SLA medio. Estos resultados respaldan reportar tanto la frecuencia como la severidad, sin descartar alternativas desfavorables.

## Límites

Cinco semillas de ruido Poisson con el mismo perfil medio y una ejecución por combinación no permiten separar variabilidad del sistema de la carga. No se afirma significancia estadística. Faltan repeticiones de sistema, escenarios independientes más largos, trazas reales, presupuestos lógicos controlados y escalamiento físico distribuido. Los resultados son específicos de Storm local sobre Windows y servicio artificial. Los avisos de limpieza de temporales de Storm no impidieron completar las corridas. El primer análisis adicional necesitó declarar enteros de 64 bits al leer CSV de tareas vacías. Se repitió la validación completa tras esa corrección.
