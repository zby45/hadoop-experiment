# -*- coding: utf-8 -*-
"""K-Means 聚类——Spark 并行化实现（PySpark RDD，伪分布式环境运行）。

与单机版使用完全相同的初始中心、欧氏距离与均值更新规则：
  1. 读取样本 RDD，广播当前聚类中心；
  2. map：为每个样本计算最近簇，输出 (簇编号, 样本)；
  3. reduceByKey：按簇聚合坐标和与样本数，均值即为新中心；
  4. 迭代至中心收敛或达到最大轮次；
  5. 将每条样本及其所属簇写出到 HDFS，并在本地控制台另存中心结果。
"""
import math
import os

from pyspark import SparkConf, SparkContext

K = 3
MAX_ITER = 10
INIT_CENTERS = [[1.0, 1.0], [6.0, 6.0], [2.0, 7.0]]
EPS = 1e-6

INPUT = os.environ.get("KMEANS_INPUT", "hdfs://localhost:9000/exp4/input")
OUT_DIR = os.environ.get("KMEANS_OUTPUT", "hdfs://localhost:9000/exp4/spark_output")


def parse(line):
    parts = line.strip().split(",")
    return [float(parts[0]), float(parts[1])]


def euclidean(a, b):
    return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)))


def nearest(p, centers):
    return min(range(K), key=lambda k: euclidean(p, centers[k]))


def main():
    conf = SparkConf().setAppName("KMeans-Spark")
    sc = SparkContext(conf=conf)

    points = sc.textFile(INPUT).map(parse).cache()
    centers = [list(c) for c in INIT_CENTERS]

    converged_iter = 0
    for it in range(1, MAX_ITER + 1):
        bc = sc.broadcast(centers)

        # (簇编号, 样本) -> (簇编号, (x 坐标和, y 坐标和, 样本数))
        assigned = points.map(lambda p: (nearest(p, bc.value), p))
        summed = assigned.mapValues(lambda p: (p[0], p[1], 1)) \
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))

        collected = summed.collect()
        new_centers = [None] * K
        for k, (sx, sy, n) in collected:
            new_centers[k] = [sx / n, sy / n]
        for k in range(K):
            if new_centers[k] is None:
                new_centers[k] = centers[k]

        shift = max(euclidean(centers[k], new_centers[k]) for k in range(K))
        centers = new_centers
        converged_iter = it
        if shift < EPS:
            break

    print("第%d轮收敛" % converged_iter)
    print("最终聚类中心：")
    center_rows = []
    for k, c in enumerate(centers):
        print("簇%d: (%.6f, %.6f)" % (k, c[0], c[1]))
        center_rows.append("%d,%.6f,%.6f" % (k, c[0], c[1]))

    # 将每条样本及其所属簇写出到 HDFS：x,y,簇编号
    bc = sc.broadcast(centers)
    labeled = points.map(
        lambda p: "%.6f,%.6f,%d" % (p[0], p[1], nearest(p, bc.value))
    )
    labeled.saveAsTextFile(OUT_DIR)

    # 本地另存中心结果，便于与单机版 single_centers.csv 做 diff 比对
    local_out = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "spark_centers.csv")
    with open(local_out, "w", encoding="utf-8") as f:
        f.write("\n".join(center_rows) + "\n")

    print("并行计算完成，结果已保存")
    sc.stop()


if __name__ == "__main__":
    main()
