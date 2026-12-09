# ADR-0003：Bronze 和 Silver 保留所有试验类型，只在 Gold 层过滤

- **状态：** 已采纳（2026-11，第一周）
- **English:** [0003-filter-study-type-in-gold.md](0003-filter-study-type-in-gold.md)

## 背景

AACT 里有干预性试验、观察性研究、扩展使用项目等多种类型。MVP 的三个问题需要不同的子集：疾病负担缺口和僵尸试验分析关注的是干预性试验（药物研发），而寻找试验的患者也可以参加观察性研究。

## 决定

- Bronze 和 Silver 保留**所有试验类型**。
- 每个 Gold 模型按自己的问题过滤：
  - `gold_zombie_trials`、`gold_burden_gap`：`study_type = 'INTERVENTIONAL'`
  - `gold_recruiting_sites`：保留所有类型，类型作为一列，供看板筛选

## 考虑过的其他方案

| 方案 | 为什么没选 |
|---|---|
| 只抽取干预性试验 | 更小、更快，但以后每个关于其他类型的新问题，都需要全量重新抽取并修改 Silver 层 |
| 在 Silver 层过滤 | Silver 就会绑定在一个用途上；招募地图需要其他类型 |

## 后果

- 抽取和存储的数据比 MVP 严格需要的更多。
- 新问题（比如观察性研究、CAR-T 专题）只需要新增一个 Gold 模型。
- 每个 Gold 模型都必须明确写出自己的过滤条件，并在模型开头的注释里说明。
