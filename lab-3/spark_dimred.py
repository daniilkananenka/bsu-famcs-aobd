import time
import numpy as np
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, PCA
from pyspark.mllib.linalg import Vectors as MLLibVectors
from pyspark.mllib.linalg.distributed import RowMatrix

spark = SparkSession.builder.appName("PCA and SVD").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

k = 10

t_load = time.perf_counter()
df = spark.read.csv("/lab/data/data.csv", inferSchema=True, header=False)
assembler = VectorAssembler(inputCols=df.columns, outputCol="features")
vec_df = assembler.transform(df).select("features").cache()
n_rows = vec_df.count()
load_time = time.perf_counter() - t_load
print(f"loaded {n_rows} rows in {load_time:.3f} s")

# 1. PCA (Spark ML)
t0 = time.perf_counter()
pca = PCA(k=k, inputCol="features", outputCol="pcaFeatures")
pca_model = pca.fit(vec_df)
pca_res = pca_model.transform(vec_df)
pca_proj = np.array([r.pcaFeatures.toArray() for r in pca_res.select("pcaFeatures").collect()])
pca_time = time.perf_counter() - t0

explained = pca_model.explainedVariance.toArray()
pc = pca_model.pc.toArray()  # (50, 10)
np.savetxt("/lab/data/spark_pca.csv", pca_proj, delimiter=",", fmt="%.6f")

# 2. SVD (Spark MLlib RowMatrix)
rdd = vec_df.rdd.map(lambda r: MLLibVectors.dense(r.features.toArray())).cache()
rdd.count()

t0 = time.perf_counter()
mat = RowMatrix(rdd)
svd = mat.computeSVD(k, computeU=True)
s_vals = svd.s.toArray()
v_mat = svd.V.toArray()  # (50, 10)
u_mat = np.array([r.toArray() for r in svd.U.rows.collect()])
svd_proj = u_mat * s_vals
svd_time = time.perf_counter() - t0

np.savetxt("/lab/data/spark_svd.csv", svd_proj, delimiter=",", fmt="%.6f")

# ошибка восстановления MSE
X = np.array([r.features.toArray() for r in vec_df.collect()])
# Spark PCA.transform не вычитает среднее: X_proj = X @ pc, поэтому для восстановления центрируем
X_centered = X - X.mean(axis=0)
pca_centered_proj = X_centered @ pc
mse_pca = float(np.mean((X_centered - pca_centered_proj @ pc.T) ** 2))
mse_svd = float(np.mean((X - svd_proj @ v_mat.T) ** 2))

print(f"\n=== Spark ML / MLlib (k={k}) ===")
print(f"PCA time: {pca_time:.3f} s")
print("PCA explained variance:", np.round(explained, 4))
print("PCA explained sum:", round(float(explained.sum()), 4))
print(f"PCA reconstruction MSE: {mse_pca:.6f}")

print(f"\nSVD time: {svd_time:.3f} s")
print("SVD singular values:", np.round(s_vals, 2))
print(f"SVD reconstruction MSE: {mse_svd:.6f}")

spark.stop()
