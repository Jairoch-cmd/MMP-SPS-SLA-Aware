# Severidad condicional de los incumplimientos

Sea L = (completed_ns − scheduled_ns)/10⁶ en milisegundos. Se conserva un evento si L > 1000, usando enteros en nanosegundos para decidir. La latencia incluye retraso en origen y drenaje, hasta terminar el bolt. El exceso D = L − 1000 cuantifica la demora adicional sobre el límite. Los percentiles usan interpolación lineal. Los identificadores y porcentajes de incumplimiento se verificaron para las 49 corridas.

## Resumen principal

Las cifras siguientes son segundos de latencia total únicamente entre tardíos. Se promedian las medias y los percentiles calculados por corrida, dando igual peso a cada semilla. Los conteos son sumas.

Fase | Política | Tardíos | Media | p95 | p99 | Exceso medio
---|---|---:|---:|---:|---:|---:
Exploración | RMSE | 15.719 | 3,095 | 4,937 | 5,252 | 2,095
Exploración | Asym-4 | 13.010 | 6,983 | 11,471 | 11,984 | 5,983
Confirmación | RMSE | 36.413 | 3,578 | 5,616 | 5,958 | 2,578
Confirmación | Asym-4 | 33.330 | 5,317 | 8,219 | 8,631 | 4,317

En confirmación la diferencia media pareada Asym-4 menos RMSE fue +1,739 s. La mediana de las cinco diferencias fue +0,016 s. La media de las latencias tardías aumentó en cuatro semillas. Dos explican casi todo el aumento.

Semilla | Δ tardíos | Δ media (ms) | Δ p95 (ms) | Δ p99 (ms)
---|---:|---:|---:|---:
303 | −1952 | 6453,16 | 9890,99 | 10164,11
404 | 10 | 16,35 | 18,79 | 25,72
505 | −5 | 8,27 | −28,96 | −32,56
606 | −1132 | 2287,78 | 3241,52 | 3313,88
707 | −4 | −68,40 | −110,18 | −108,91

## Distribución agrupada

Al reunir los eventos tardíos de las cinco semillas por política, la media, p50, p95 y p99 fueron respectivamente 3,522, 3,017, 5,717 y 7,993 s para RMSE y 5,072, 4,329, 12,178 y 14,711 s para Asym-4. Estos cuantiles responden a la pregunta sobre un evento tardío de toda la campaña. Difieren de promediar cuantiles porque las distribuciones y el número de tardíos varían entre corridas.

Los CSV usan milisegundos. all agrupa todos los eventos de una corrida, late limita la muestra a los incumplimientos y excess mide el exceso en esa muestra. tardios_agrupados.csv contiene latencia total condicional por política.

## Interpretación y amenazas

El menor porcentaje tardío observado con Asym-4 coexistió con mayor severidad condicional media. La pertenencia al grupo tardío depende de la política. Por ejemplo, rescatar eventos apenas por encima del umbral podría elevar la media de los restantes sin empeorar sus latencias. No se deduce que los mismos eventos empeoraran individualmente.

Los pares comparten entradas, pero cada ejecución tiene su propia temporización. Se dispone de cinco pares confirmatorios por contraste, sin repeticiones del sistema por semilla. Los eventos comparten colas y decisiones. No se afirma significancia. Los escenarios de diez segundos tienen orden fijo, memoria de carga y un pronóstico por tramo. El servicio artificial, el arranque en frío, el bloqueo HTTP y el uso de un único equipo restringen la generalización. El gasto lógico fue desigual y no mide recursos físicos. Se mantienen aparte las dos semillas utilizadas para seleccionar Asym-4.
