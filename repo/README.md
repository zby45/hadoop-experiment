# 实验四 并行化数据挖掘算法设计（K-Means 聚类）

## 实验内容

基于 Spark 伪分布式环境，自选数据集并实现一种数据挖掘算法——K-Means 聚类，分别用**单机非并行**与 **Spark 并行化**两种方式完成，对比两种实现的聚类结果，要求结果完全一致。

- **算法**：K-Means 聚类，K=3，最大迭代 10 轮，欧氏距离，固定初始中心。
- **单机版**：纯 Python 标准库实现，在单机环境完成聚类。
- **并行版**：PySpark RDD 实现，在伪分布式环境下通过 map / reduceByKey 分布式完成簇分配与中心更新。

实验环境：Ubuntu 22.04 64 位、OpenJDK 1.8、Hadoop 3.3.6（伪分布式）、Spark 3.5.9（bin-hadoop3，Scala 2.12.18）、Python 3.10.12 / PySpark 3.5.9。

## 目录结构与文件说明

```
.
├── data/
│   ├── generate_data.py      # 生成三簇二维正态分布数据集（固定种子 42）
│   └── data.csv              # 100 条二维样本，两列逗号分隔：x, y
├── single/
│   └── kmeans_single.py      # 单机非并行 K-Means（Python 标准库）
├── spark/
│   └── kmeans_spark.py       # Spark 并行化 K-Means（PySpark RDD）
└── README.md
```

## 数据集

`generate_data.py` 以随机种子 42 生成 100 条二维样本，分三簇：

| 簇 | 中心 | 样本数 | 分布 |
| --- | --- | --- | --- |
| A | (2, 2) | 30 | 正态分布，σ=0.5 |
| B | (7, 7) | 35 | 正态分布，σ=0.5 |
| C | (3, 8) | 35 | 正态分布，σ=0.5 |

固定初始聚类中心：`[[1.0, 1.0], [6.0, 6.0], [2.0, 7.0]]`。

## 运行方式

### 1. 生成数据集

```bash
cd data
python3 generate_data.py
```

### 2. 单机非并行版本

```bash
cd single
python3 kmeans_single.py
```

程序读取 `../data/data.csv`，迭代分配样本并更新中心，收敛后在控制台打印最终聚类中心，并写出 `single_centers.csv`（簇编号, x, y）。

### 3. 上传数据到 HDFS

```bash
hdfs dfs -mkdir -p /exp4/input
hdfs dfs -put ../data/data.csv /exp4/input/
```

### 4. Spark 并行化版本

```bash
cd spark
spark-submit kmeans_spark.py
```

输入、输出路径可用环境变量覆盖，默认：

- 输入：`hdfs://localhost:9000/exp4/input`
- 输出：`hdfs://localhost:9000/exp4/spark_output`（每条样本 `x,y,簇编号`）

作业在分布式环境下完成簇分配与中心聚合，控制台打印最终聚类中心，并在本地写出 `spark_centers.csv`。

### 5. 结果一致性比对

```bash
diff single/single_centers.csv spark/spark_centers.csv
```

两文件无输出即表示两种实现的聚类中心完全一致。

## 输出结果

两种实现均在第 2 轮收敛，最终聚类中心完全一致：

```
簇0: (1.927924, 1.917422)
簇1: (6.981602, 7.025230)
簇2: (2.915085, 8.094155)
```

三簇分别对应数据集中围绕 (2, 2)、(7, 7)、(3, 8) 的样本群；单机版与 Spark 并行版中心数值逐项相同，`diff` 无差异输出。
