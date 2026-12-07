# генерация датасета 10000 x 50 с вытянутыми кластерами
import os
import numpy as np
from sklearn.datasets import make_blobs

rng = np.random.default_rng(42)
os.makedirs("data", exist_ok=True)

n_samples, n_features, n_clusters = 10000, 50, 4
X, y = make_blobs(
    n_samples=n_samples,
    n_features=n_features,
    centers=n_clusters,
    cluster_std=1.0,
    center_box=(-15.0, 15.0),
    random_state=42,
)

# вытягиваем каждый кластер вдоль 2 случайных осей (получаются вытянутые кластеры)
X_stretched = np.zeros_like(X)
scales = np.concatenate([[25.0, 10.0], np.full(n_features - 2, 1.0)])
for c in range(n_clusters):
    mask = y == c
    center = X[mask].mean(axis=0)
    q, _ = np.linalg.qr(rng.standard_normal((n_features, n_features)))
    local = (X[mask] - center) * scales
    X_stretched[mask] = local @ q + center

np.savetxt("data/data.csv", X_stretched, delimiter=",", fmt="%.6f")
np.savetxt("data/labels.csv", y, fmt="%d")
print("shape:", X_stretched.shape, "clusters:", n_clusters)
