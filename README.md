# MMP-SPS-SLA-Aware

**Asymmetric Prediction Errors in Adaptive Scaling: Beyond RMSE for SLA-Aware Model Selection**

Proyecto de Sistemas de Procesamiento para Big Data, Universidad Diego Portales. Estudia cómo penalizar las subestimaciones de tráfico afecta al cumplimiento de un SLA de un segundo. Se inspira en [MMP-SPS](https://doi.org/10.1016/j.future.2026.108461). La implementación utiliza Apache Storm 2.8.0 LocalCluster y una API predictiva local en Python.

[Resultados completos](mmp_storm/RESULTADOS_FINALES.md) · [Metodología](mmp_storm/EXPERIMENTO.md) · [Asym-4 y pseudocódigo](paper/ASYM4.md) · [Bibliografía](paper/REFERENCIAS.md) · [Material del artículo](https://github.com/Jairoch-cmd/MMP-SPS-SLA-Aware/releases/tag/v1.0.0-experimental)

## Resultados

Se verificaron **49 ejecuciones y 1.013.565 eventos**. La [exploración](paper/exploracion/corridas.csv) usó dos semillas para seleccionar Asym-4. La [confirmación](paper/confirmacion/corridas.csv) empleó cinco semillas distintas, 35 corridas y 723.758 eventos. La tabla muestra medias por corrida de la confirmación.

| Política | Fuera del SLA | RMSE (eventos/s) | Réplica-segundos lógicos |
|---|---:|---:|---:|
| RMSE | 35,217 % | 265,22 | 221 |
| Asym-2 | 35,441 % | 267,29 | 223 |
| Asym-4 | 32,232 % | 273,96 | 225 |
| Asym-8 | 32,220 % | 275,10 | 225 |
| RMSE +10 % | 34,364 % | 265,22 | 233 |
| SLA-Cost | 40,003 % | 321,35 | 220 |
| Adaptive | 37,763 % | 301,46 | 219 |

Asym-4 redujo el incumplimiento medio en 2,985 puntos porcentuales frente a RMSE. Entre los eventos tardíos, la [latencia media condicional](paper/SEVERIDAD.md) aumentó de 3,58 a 5,32 s. Dos semillas concentran la mejora del SLA y coinciden con mayor gasto lógico. No se demostró superioridad estadística ni ahorro físico.

![Resultados por semilla](mmp_storm/analysis/01_sla.png)

Cada traza Poisson contiene 60 s de historial y 40 s de observación. Los tramos estable, periódico, ráfaga y escalón comparten cola y estado. Cada 10 s se elige un modelo con errores pasados y cada 5 s se ajustan los destinos activos. Los 12 ejecutores permanecen desplegados. La latencia incluye la espera desde la llegada programada hasta terminar el servicio artificial.

## Código y datos

| Componente | Ubicación |
|---|---|
| Topología Java, spout y bolts | [AdaptiveStorm.java](mmp_storm/storm/src/main/java/udp/bigdata/AdaptiveStorm.java) |
| Modelos, pérdidas y API Python | [experiment.py](mmp_storm/experiment.py), [model_selector.py](mmp_storm/model_selector.py), [serve_selector.py](mmp_storm/serve_selector.py) |
| Compilación y ejecución | [run_storm.py](mmp_storm/run_storm.py), [campaign.py](mmp_storm/campaign.py), [confirm.py](mmp_storm/confirm.py) |
| Trazas por semilla, eventos, ACK y decisiones | [Exploración](mmp_storm/paired), [Confirmación](mmp_storm/confirmation) |
| Estadísticas, series y seis figuras PDF y PNG | [analysis](mmp_storm/analysis), [paper](paper) |
| Validación y análisis | [validate.py](mmp_storm/validate.py), [summarize_storm.py](mmp_storm/summarize_storm.py), [severidad.py](paper/severidad.py) |

Los pilotos históricos y las trazas alternativas de data quedan fuera de los 49 ensayos. Los archivos config.txt conservan rutas históricas del equipo original. Las trazas utilizadas están en el CSV de cada semilla.

## Reproducción en Windows

Usar un clon de trabajo para regenerar salidas. Se usaron Python 3.10.8 y Temurin JDK 21.0.13.1 con java y javac en PATH. Desde la raíz, en PowerShell:

~~~powershell
python -m venv .venv
.venv/Scripts/python -m pip install -r mmp_storm/lock310.txt
~~~

Para revisar la severidad sin levantar Storm, ejecutar `.venv/Scripts/python paper/severidad.py`. Para recalcular tablas, verificar los eventos y regenerar figuras sobre los directorios originales, ejecutar desde mmp_storm `../.venv/Scripts/python validate.py`. Estos comandos regeneran archivos derivados. Evitar Python con -O porque desactiva verificaciones.

Para repetir las campañas, extraer [Apache Storm 2.8.0](https://archive.apache.org/dist/storm/apache-storm-2.8.0/apache-storm-2.8.0.tar.gz) en la raíz como apache-storm-2.8.0. Desde la raíz usar directorios de salida nuevos y mantener libre el puerto local 15000.

~~~powershell
Set-Location mmp_storm
../.venv/Scripts/python campaign.py nueva_exploracion
../.venv/Scripts/python confirm.py nueva_confirmacion
~~~

El lanzador compila Java e inicia la API. Para validar una repetición completa, en otra copia de trabajo colocar ambas salidas con los nombres paired y confirmation que espera validate.py. La carga es reproducible, pero los tiempos de servicio y planificación del sistema pueden variar.
