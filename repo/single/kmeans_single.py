# -*- coding: utf-8 -*-
"""K-Means 聚类——单机非并行实现（Python 标准库，无第三方依赖）。

流程：读取二维样本 -> 按欧氏距离分配到最近初始中心 -> 按簇内均值更新中心
     -> 重复直到中心收敛或达到最大迭代轮次 -> 输出最终聚类中心。
与 Spark 并行版使用完全相同的初始中心、距离度量与更新规则，结果一致。
"""
import csv
import math
import os

K = 3
MAX_ITER = 10
# 固定初始聚类中心，两版本保持一致
INIT_CENTERS = [[1.0, 1.0], [6.0, 6.0], [2.0, 7.0]]
EPS = 1e-6

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "data.csv")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "single_centers.csv")


def load_points(path):
    points = []
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.reader(f):
            if not row:
                continue
            points.append([float(row[0]), float(row[1])])
    return points


def euclidean(a, b):
    return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)))


def main():
    points = load_points(DATA)
    centers = [list(c) for c in INIT_CENTERS]

    converged_iter = 0
    for it in range(1, MAX_ITER + 1):
        # 1. 分配：每个样本归入距离最近的簇
        labels = []
        for p in points:
            dists = [euclidean(p, c) for c in centers]
            labels.append(dists.index(min(dists)))

        # 2. 更新：按簇内样本均值计算新中心
        new_centers = []
        for k in range(K):
            members = [points[i] for i in range(len(points)) if labels[i] == k]
            if members:
                cx = sum(m[0] for m in members) / len(members)
                cy = sum(m[1] for m in members) / len(members)
                new_centers.append([cx, cy])
            else:
                new_centers.append(centers[k])

        # 3. 收敛判断：各中心最大位移小于阈值
        shift = max(euclidean(centers[k], new_centers[k]) for k in range(K))
        centers = new_centers
        converged_iter = it
        if shift < EPS:
            break

    print("第%d轮收敛" % converged_iter)
    print("最终聚类中心：")
    with open(OUT, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        for k, c in enumerate(centers):
            print("簇%d: (%.6f, %.6f)" % (k, c[0], c[1]))
            writer.writerow([k, "%.6f" % c[0], "%.6f" % c[1]])
    print("结果已保存到 single_centers.csv")


if __name__ == "__main__":
    main()
