# -*- coding: utf-8 -*-
"""生成 K-Means 测试数据集：三簇二维正态分布，固定随机种子 42 可复现。

三簇中心与样本数：
    簇 A：中心 (2, 2)，30 条
    簇 B：中心 (7, 7)，35 条
    簇 C：中心 (3, 8)，35 条
各簇样本服从标准差 sigma=0.5 的二维正态分布，共 100 条。
输出 data.csv，两列逗号分隔：x, y。
"""
import csv
import os

import numpy as np

SEED = 42
SIGMA = 0.5
# (中心 x, 中心 y, 样本数)
CLUSTERS = [(2.0, 2.0, 30), (7.0, 7.0, 35), (3.0, 8.0, 35)]


def main():
    np.random.seed(SEED)
    points = []
    for cx, cy, n in CLUSTERS:
        x = np.random.normal(cx, SIGMA, n)
        y = np.random.normal(cy, SIGMA, n)
        points.extend(zip(x, y))

    # 打散样本顺序，避免同簇样本连续排列
    np.random.shuffle(points)

    out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        for x, y in points:
            writer.writerow(["%.6f" % x, "%.6f" % y])

    print("已生成 %d 条样本 -> %s" % (len(points), out))


if __name__ == "__main__":
    main()
