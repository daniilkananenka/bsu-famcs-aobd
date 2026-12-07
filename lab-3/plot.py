import os
import numpy as np
import matplotlib.pyplot as plt

os.makedirs("plots", exist_ok=True)

y = np.loadtxt("data/labels.csv", dtype=int)
sp_pca = np.loadtxt("data/spark_pca.csv", delimiter=",")
sp_svd = np.loadtxt("data/spark_svd.csv", delimiter=",")
tf_pca = np.loadtxt("data/tf_pca.csv", delimiter=",")
tf_svd = np.loadtxt("data/tf_svd.csv", delimiter=",")

# 1. Визуализация первых 2 компонент (вытянутые кластеры)
fig, axes = plt.subplots(2, 2, figsize=(10, 8))
items = [
    (axes[0, 0], sp_pca, "Spark ML — PCA"),
    (axes[0, 1], tf_pca, "TensorFlow — PCA"),
    (axes[1, 0], sp_svd, "Spark MLlib — SVD"),
    (axes[1, 1], tf_svd, "TensorFlow — SVD"),
]
for ax, proj, title in items:
    ax.scatter(proj[:, 0], proj[:, 1], c=y, cmap="tab10", s=4, alpha=0.6)
    ax.set_title(title)
    ax.set_xlabel("Компонента 1")
    ax.set_ylabel("Компонента 2")
    ax.grid(True, alpha=0.3)

fig.tight_layout()
fig.savefig("plots/clusters.png", dpi=150)
plt.close(fig)

# 2. Объяснённая дисперсия и сравнение скорости
explained = np.array([0.3171, 0.2523, 0.2416, 0.0520, 0.0424, 0.0374, 0.0244, 0.0089, 0.0061, 0.0044])
cum = np.cumsum(explained) * 100

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 4))

ks = np.arange(1, 11)
ax1.bar(ks, explained * 100, alpha=0.7, label="Доля компоненты")
ax1.plot(ks, cum, "o-", color="tab:red", label="Накопленная сумма")
ax1.set_title("Объяснённая дисперсия PCA (k=1..10)")
ax1.set_xlabel("Компонента")
ax1.set_ylabel("Дисперсия, %")
ax1.set_xticks(ks)
ax1.grid(True, alpha=0.3)
ax1.legend()

names = ["Spark PCA", "Spark SVD", "TF PCA", "TF SVD"]
times = [7.537, 1.496, 0.0086, 0.0502]
bars = ax2.bar(names, times, color=["tab:blue", "tab:cyan", "tab:orange", "tab:red"])
ax2.set_yscale("log")
ax2.set_ylim(0.003, 25)
ax2.set_title("Время расчёта (лог. шкала)")
ax2.set_ylabel("Время, с")
ax2.grid(True, axis="y", alpha=0.3)
for bar, t in zip(bars, times):
    ax2.text(bar.get_x() + bar.get_width() / 2, t * 1.15, f"{t:.4g} с", ha="center", va="bottom", fontsize=9)

fig.tight_layout()
fig.savefig("plots/comparison.png", dpi=150)
plt.close(fig)
print("saved plots/clusters.png and plots/comparison.png")
