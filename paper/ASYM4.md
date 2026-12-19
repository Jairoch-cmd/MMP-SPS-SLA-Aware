# Asym-4 | Regla de selección evaluada

Para un candidato m y segundo i, el residuo firmado es eᵢₘ = yᵢ − ŷᵢₘ en eventos/s. La pérdida asimétrica de selección es

    A₄(m) = √[(1/30) Σᵢ (1 + 3·I[eᵢₘ > 0]) eᵢₘ²]
    m* = arg minₘ A₄(m)

A igual magnitud, subestimar multiplica por cuatro la contribución cuadrática antes de extraer la raíz. El RMSE de evaluación conserva peso unitario en ambas direcciones. La asimetría afecta la elección del predictor, sin añadir una reserva explícita. Los empates favorecen al primero en el orden Basic, LR, FFT, ANN, RF, Bayesian, SGD, Ridge, SVM.

## Pseudocódigo para las corridas de 40 segundos

    para t en {0, 10, 20, 30}:
        H ← oferta[t−60:t]                    # extremo derecho excluido
        para j en {30, 40, 50}:
            P[j−30:j, :] ← pronosticar_todos(H[j−30:j], horizonte=10, semilla=101)
        para cada modelo m:
            e ← H[30:60] − P[:, m]
            A[m] ← raíz(media(si e > 0 entonces 4·e² si no e²))
        elegido ← primer mínimo de A
        F ← pronosticar_todos(H[30:60], 10, 101)[:, elegido]
        para k en {0, 5} al llegar al segundo t+k:
            B ← emitidos sin ACK + oferta anterior aún sin emitir
            r ← limitar(techo((B + suma(F[k:k+5])) / 500), 1, 12)
            repartir nuevas tuplas entre los primeros r destinos durante 5 s

Cada ajuste histórico precede a sus diez objetivos. El divisor es 5 s × 100 eventos/s por destino. La decisión a mitad de horizonte actualiza pendientes y conserva el pronóstico. El servicio exige 10 ms nominales por evento. Las nueve familias usan los ajustes de experiment.py. Esta regla es la variante local investigada y no se atribuye a los autores de MMP-SPS.
