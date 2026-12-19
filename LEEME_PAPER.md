# Material del artículo | MMP-SPS y selección asimétrica

La confirmación muestra menos incumplimientos medios con Asym-4 y mayor latencia entre los eventos que superan el umbral. La magnitud varía entre semillas. El análisis de severidad es posterior a la campaña y descriptivo.

## Guía de archivos

- [Metodología y entorno](mmp_storm/EXPERIMENTO.md) y [auditoría y resultados](mmp_storm/RESULTADOS_FINALES.md). Los documentos originales se conservan sin cambios. Las menciones al piloto, al archivo externo y a la instalación local son históricas. El material incluye exclusivamente las dos campañas de 14 y 35 corridas.
- [Severidad y amenazas a la validez](paper/SEVERIDAD.md), [definición y pseudocódigo](paper/ASYM4.md) y [bibliografía](paper/REFERENCIAS.md).
- [Exploración](paper/exploracion/corridas.csv) y [confirmación](paper/confirmacion/corridas.csv). Cada carpeta contiene diferencias respecto a RMSE dentro de semilla, estadísticas de niveles y diferencias con desviación muestral y mediana, y datos agregados de eventos tardíos por política.
- mmp_storm/analysis contiene las seis figuras confirmatorias en PDF vectorial y PNG de 400 ppp. Los CSV paired y confirmation contienen segmentos y totales, identificados por scene. Filtrar total antes de sumar eventos. Los archivos seconds contienen series por segundo. stats, differences y delta_stats corresponden a confirmación.
- mmp_storm/paired y mmp_storm/confirmation contienen trazas, configuraciones, decisiones, ACK y eventos de cada tarea. La ruta trace en config.txt identifica la ubicación original. Para trabajar en otro equipo usar el CSV de la semilla dentro de la carpeta de la campaña.
- En mmp_storm, model_selector.py y serve_selector.py implementan selección y API. experiment.py aporta los predictores y una simulación separada. La topología está en storm/src/main/java/udp/bigdata/AdaptiveStorm.java. campaign.py y confirm.py son los lanzadores históricos. Los resultados proceden de Storm LocalCluster.
- Versión de referencia del proyecto 4b1d963. Windows, Temurin 21.0.13.1, Apache Storm 2.8.0, Python 3.10.8. Versiones exactas en mmp_storm/lock310.txt. No se incluyen dependencias instaladas.

Para recalcular solo la severidad, extraer el ZIP e instalar el archivo lock310.txt en un entorno Python 3.10 aislado. Ejecutar desde la raíz:

    python paper/severidad.py

Este análisis lee eventos existentes y regenera los CSV de paper. No requiere Storm. MANIFEST.sha256 registra los archivos entregados antes de regenerar resultados.
