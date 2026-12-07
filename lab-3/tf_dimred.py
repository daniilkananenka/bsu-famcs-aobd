import time
import numpy as np
import tensorflow as tf

k = 10

t_load = time.perf_counter()
X_np = np.loadtxt("/lab/data/data.csv", delimiter=",")
X = tf.constant(X_np, dtype=tf.float64)
load_time = time.perf_counter() - t_load
print(f"loaded {tuple(X.shape)} in {load_time:.3f} s")


def run_pca(X, k):
    mean = tf.reduce_mean(X, axis=0)
    X_c = X - mean
    n = tf.cast(tf.shape(X)[0] - 1, X.dtype)
    cov = tf.matmul(X_c, X_c, transpose_a=True) / n
    eigvals, eigvecs = tf.linalg.eigh(cov)
    idx = tf.argsort(eigvals, direction="DESCENDING")
    eigvals_desc = tf.gather(eigvals, idx)
    components = tf.gather(eigvecs, idx[:k], axis=1)
    proj = tf.matmul(X_c, components)
    explained = eigvals_desc[:k] / tf.reduce_sum(eigvals_desc)
    return proj, components, mean, explained


def run_svd(X, k):
    s, u, v = tf.linalg.svd(X, full_matrices=False)
    s_k = s[:k]
    u_k = u[:, :k]
    v_k = v[:, :k]
    proj = u_k * s_k
    return proj, s_k, v_k


# прогрев
_ = run_pca(X, k)
_ = run_svd(X, k)

t0 = time.perf_counter()
pca_proj, components, mean, explained = run_pca(X, k)
pca_time = time.perf_counter() - t0

t0 = time.perf_counter()
svd_proj, s_vals, v_k = run_svd(X, k)
svd_time = time.perf_counter() - t0

mse_pca = float(tf.reduce_mean(tf.square(X - (tf.matmul(pca_proj, components, transpose_b=True) + mean))).numpy())
mse_svd = float(tf.reduce_mean(tf.square(X - tf.matmul(svd_proj, v_k, transpose_b=True))).numpy())

np.savetxt("/lab/data/tf_pca.csv", pca_proj.numpy(), delimiter=",", fmt="%.6f")
np.savetxt("/lab/data/tf_svd.csv", svd_proj.numpy(), delimiter=",", fmt="%.6f")

print(f"\n=== TensorFlow (k={k}) ===")
print(f"PCA time: {pca_time:.4f} s")
print("PCA explained variance:", np.round(explained.numpy(), 4))
print("PCA explained sum:", round(float(tf.reduce_sum(explained).numpy()), 4))
print(f"PCA reconstruction MSE: {mse_pca:.6f}")

print(f"\nSVD time: {svd_time:.4f} s")
print("SVD singular values:", np.round(s_vals.numpy(), 2))
print(f"SVD reconstruction MSE: {mse_svd:.6f}")
