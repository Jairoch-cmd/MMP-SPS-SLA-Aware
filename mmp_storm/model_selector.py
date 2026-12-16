"""Model selection only: forecast errors must be from completed intervals."""
import numpy as np

def scores(actual, forecasts, alpha=1.0):
    """Forecast matrix [observed time, model]. alpha >= 1 penalizes underprediction."""
    y = np.asarray(actual, dtype=float)
    p = np.asarray(forecasts, dtype=float)
    if y.ndim != 1 or p.ndim != 2 or p.shape[0] != len(y) or len(y) == 0:
        raise ValueError("Need aligned, nonempty observed history and forecasts")
    if alpha < 1 or not np.isfinite(alpha) or not np.all(np.isfinite(p)) or not np.all(np.isfinite(y)):
        raise ValueError("Inputs must be finite and alpha >= 1")
    e = y[:, None] - p
    return np.sqrt(np.mean(np.where(e > 0, alpha, 1.) * e**2, axis=0))

def choose(actual, forecasts, alpha=1.0):
    """Deterministic tie breaking: first model in declared order."""
    return int(np.argmin(scores(actual, forecasts, alpha)))
