# Resultados piloto ejecutado realmente en Apache Storm 2.8.0

Evaluación: 30 segundos de replay de una carga sintética de ráfagas.
20.195 eventos ofrecidos por estrategia; 60.585 eventos entre las tres
corridas. Los 20.195 eventos de cada variante tienen registro individual
y ACK; cero fallos, pérdidas, pendientes al término y fallbacks de API.
12 bolts desplegados en cada topología de un worker; r tareas reciben
nuevos eventos. Tiempo nominal de servicio: 10 ms. SLA: <=1000 ms.
Los datos originales del paper no estaban disponibles.

| Indicador | RMSE | Asym4 | RMSE+10% reserva |
|---|---:|---:|---:|
| Incumplimiento SLA (%) | 31.998 | 32.424 | 26.338 |
| Eventos fuera SLA | 6462 | 6548 | 5319 |
| Latencia media (ms) | 1018.856 | 1033.451 | 634.627 |
| Latencia p95 (ms) | 3761.843 | 3806.353 | 2388.036 |
| Latencia p99 (ms) | 3935.738 | 3987.730 | 2513.781 |
| Media réplicas lógicas | 8.333 | 8.667 | 8.833 |
| Réplica-segundos lógicos | 250 | 260 | 265 |
| Throughput en fase observada (eventos/s) | 672.967 | 673.000 | 673.000 |
| Degradación throughput ponderada (%) | 17.519 | 17.692 | 15.563 |
| Cola media ofrecida sin completar | 684.233 | 694.100 | 424.500 |
| Cola máxima ofrecida sin completar | 1770 | 1789 | 1385 |
| Predicción HTTP media (ms) | 129.0 | 141.3 | 141.0 |

El selector asimétrico con alpha=4 cambió algunos predictores seleccionados
(por ejemplo, ANN en lugar de SVM en la primera ventana y LR en lugar de
Ridge en la tercera), pero no redujo el SLA incumplido: +0.426 puntos
porcentuales y +4% de réplica-segundos lógicos. RMSE+10% redujo el
incumplimiento en 5.660 puntos porcentuales (17.7% relativo), p95 en
36.5%, con 6% más réplica-segundos lógicos.

El piloto demuestra integración y medición con el motor real, y confirma
que la penalización por dirección del error NO garantiza una menor
latencia: todos los candidatos pueden subestimar un cambio brusco, y las
colas derivadas de decisiones previas pueden persistir. El margen fijo
es un control adicional, no una contribución novedosa por sí solo.

No interpretar los resultados como estadísticamente concluyentes: solo
una corrida por política, 30 segundos, una carga sintética, servicio
artificial, un solo operador y asignación lógica. Las pruebas completas
deben incluir varias trazas y semillas, mismo input pareado y mayor
duración. El siguiente experimento debería evaluar un margen de
seguridad adaptativo calibrado con residuales pasados y comparar el
beneficio en SLA a igualdad de presupuesto lógico.
