# Experimento local MMP-SPS

## Reproducción en Windows

Desde bigdata, usar JDK 21 con javac en PATH y Python 3.10.8. Extraer [Storm 2.8.0](https://archive.apache.org/dist/storm/apache-storm-2.8.0/apache-storm-2.8.0.tar.gz) aquí. PowerShell:

    python -m venv .venv
    .venv/Scripts/python -m pip install -r mmp_storm/lock310.txt
    Set-Location mmp_storm
    ../.venv/Scripts/python test_validation.py
    ../.venv/Scripts/python run_storm.py --storm-home ../apache-storm-2.8.0 --output nuevo_piloto --seconds 10 --policies Adaptive
    ../.venv/Scripts/python campaign.py nueva_campana
    ../.venv/Scripts/python report.py paired

Usar destinos nuevos. El último comando regenera el informe entregado. No usar Python con -O porque desactiva verificaciones. Git conserva el proyecto de Descargas en 51637e2. Se comprobó Git y Java Temurin 21, sin Docker en PATH ni WSL instalado. Las versiones originales de NumPy y sklearn requieren un Python más reciente. El primer intento arrancó antes de instalar pandas y se repitió al terminar. Storm avisó sobre cgroups desactivados y problemas de limpieza de temporales al cerrar en Windows. No se alteró la configuración global.

## Alcance y auditoría

El [artículo, secciones 5 y disponibilidad](https://doi.org/10.1016/j.future.2026.108461) evalúa clasificadores de tweets y DNS en once VM de GCP, incluida una topología DNS de cuatro operadores. El [repositorio](https://github.com/dwladdimiroc/adaptive-sps-storm) integra Nimbus, Go y Python. Aquí se reimplementan nueve familias, sin reproducir hiperparámetros, bandit, topologías completas ni reasignación distribuida. experiment.py contiene una simulación discreta separada. El informe usa exclusivamente eventos de LocalCluster. Las tres filas antiguas se recalcularon desde copias temporales y coinciden, lo que verifica consistencia interna sin certificar su procedencia.

El [DOI de Twitter de la referencia 27](https://doi.org/10.5683/SP2/PXF2CU) no se pudo abrir en la consulta. La [referencia 29](https://doi.org/10.1109/DASC-PICOM-CBDCOM-CYBERSCITECH49142.2020.00026) y el [catálogo CIC](https://www.unb.ca/cic/datasets/) orientan a DoHBrw2020. No se recuperaron las series transformadas exactas de los autores. Los CSV NAB existentes quedan separados. Las dos trazas nuevas son Poisson sintéticas con semillas 101 y 202. Tras 60 s a media 350, hay cuatro segmentos de 10 s con media estable 350, sinusoidal de amplitud 180 y periodo 5 s, ráfaga de 1080 durante los segundos 22–24 sobre base 350 y escalón a 800. Hay dependencia entre segmentos. Se permuta el orden de políticas por semilla.

## Método

Cada 10 s se usan 60 observaciones de carga ofrecida ya transcurridas. Para cada modelo se reconstruyen tres pronósticos de 10 s entrenando en los 30 s inmediatamente anteriores a cada bloque. El ajuste final utiliza los últimos 30 s. Semilla de estimadores 101. Para residuo e = real − pronóstico, Aα = raíz de la media de e² multiplicado por α cuando e > 0 y por 1 en otro caso. RMSE usa α=1 y Asym usa 2, 4 u 8.

Adaptive usa α=4. Para cada modelo calcula m = max(0, Q₀․₈ de las seis medias de residuos por bloque de 5 s). El nivel α/(1+α) expresa preferencia por evitar déficits. Se minimiza

    fracción tardía estimada + 0.1 × capacidad provisionada / max(1, llegadas)
    + 0.1 × A₄ / max(1, media observada).

Los dos primeros términos provienen de reproducir los 30 s pasados con cola FIFO inicialmente vacía, capacidad 100 por tarea y segundo, SLA 1 s y predicciones incrementadas en m. SLA_cost usa esos términos sin margen ni A. La calibración y evaluación del margen comparten datos pasados, con posible optimismo y solo seis bloques. Ningún objetivo futuro entra en el ajuste. La aproximación ignora demoras del motor y desequilibrio entre tareas.

Cada 5 s se asignan entre 1 y 12 destinos por techo de (pendientes + demanda prevista ajustada) / 500. La reserva fija multiplica solo la demanda por 1,10. El presupuesto común es un worker con 12 ejecutores de servicio durante 40 s (480 ejecutor-segundos nominales sin drenaje). No equivale a CPU reservada ni a igual consumo lógico. El servicio artificial espera 10 ms como mínimo. Las tareas desactivadas pueden seguir drenando. No inferir ahorro energético o financiero.

## Lectura de resultados

paired/runs.csv contiene las métricas por corrida. summary.csv da media y desviación estándar muestral entre semillas. paired_delta.csv resta RMSE dentro de cada semilla. windows.csv permite diagnosticar pronóstico y cola. results.pdf es vectorial. RMSE y MAE por segundo usan la salida HTTP, con margen adaptativo incluido y antes de la reserva fija aplicada en Java. under_pct cuenta segundos con déficit estricto. Se contrastan sumas por bloque y modelo con decisions.csv. El tiempo HTTP incluye entrenamiento, selección y transporte y bloquea el spout. La latencia parte del instante programado hasta completar el bolt, incluido drenaje. Throughput y backlog usan solo los 40 s. Las réplicas lógicas cuentan destinos habilitados por intervalo nominal. No se estima significación con dos semillas ni se extrapola a producción.

## Interpretación de paired

Asym4 tuvo el menor incumplimiento medio (31,425 %), con 5 réplica-segundos lógicos adicionales respecto de RMSE. Asym8 obtuvo menor error predictivo que Asym4 pero mayor incumplimiento. En 101, Asym4 y RMSE consumieron ambos 220 réplica-segundos y registraron 31,466 % y 36,513 % de incumplimiento. Es una coincidencia observada de consumo, sin control experimental del gasto lógico exacto.

Adaptive mejoró 5,795 puntos en 101 y empeoró 12,077 en 202. En el escalón de 202, la ANN con margen de 105,89 eventos/s predijo 1.455 eventos frente a 8.047 reales. La cola pasó de 1.795 a 3.007 pendientes en cinco segundos. El cuantil de errores pasados no cubrió la extrapolación descendente al cambiar de régimen. Sería útil contrastar una regla de persistencia mínima en trazas nuevas, sin reajustar esta campaña.

Se validaron 289.807 ACK. Matplotlib usó caché temporal por restricciones de escritura en el perfil. Los logs locales quedan fuera del commit por defecto, salvo los originales. El piloto nuevo está en pilot/Adaptive.
