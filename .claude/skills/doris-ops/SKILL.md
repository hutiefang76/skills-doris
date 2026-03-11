---
name: doris-ops
description: "Query, inspect, alter and advise Apache Doris tables via JDBC. Use when asked about Doris表查询, DDL查看, 行数统计, 数据采样, 表结构检查, 分区, 分桶, 属性, 修改表结构, 修改属性, 最佳实践, VARIANT字段, ods_mongo schema inspection. Keywords: doris, 表结构, DDL, 分区, 分桶, 行数, 采样, 属性, alter, advice, VARIANT, query, inspect."
allowed-tools: Bash, Read
---

# Doris Ops — Apache Doris 表运维与最佳实践

**Skill root**: Locate the directory containing `doris_ops.py`.
Search order (stop at first match):
1. `~/workspace/skills/doris-ops`
2. `D:\workspace\skills\doris-ops` (Windows default)
3. Fallback: `find ~ -name "doris_ops.py" -maxdepth 6 2>/dev/null | head -1 | xargs dirname`

All commands below `cd` into skill root first.

## Pre-flight Check

```bash
ls <skill_root>/doris_ops.py
ls <skill_root>/config.ini
python -c "import mysql.connector" 2>&1
```

| Failure | Tell user |
|---------|-----------|
| `doris_ops.py` not found | "请确认 skill 目录存在" |
| `config.ini` missing | "请复制 `config.ini.example` → `config.ini`，填入 Doris 凭证" |
| `mysql.connector` not found | "请运行 `<skill_root>/setup.bat` 安装依赖" |

## Decision Tree

```
User request
├─ 查看表列表/概览     → tables
├─ 表是否存在          → exists <table>
├─ 查看表结构/DDL      → ddl <table> [--partitions]
├─ 全面检查(列/分区/桶/属性) → inspect <table>
├─ 查看行数            → count <table1> [table2...]
├─ 数据采样            → sample <table> [--limit N]
├─ 执行 SQL            → query "SELECT ..."
├─ 修改表结构          → alter <table> add-column/drop-column/modify-column --confirm
├─ 修改表属性          → alter <table> set-property --key K --value V --confirm
└─ 最佳实践建议        → advice <table>
```

## Commands

```bash
cd <skill_root>

# 列出所有表
python doris_ops.py tables

# 检查表是否存在
python doris_ops.py exists event_data vehicle_gnss

# 查看 DDL
python doris_ops.py ddl event_data --partitions

# 全面检查（列、分区、分桶、属性、行数）
python doris_ops.py inspect event_data

# 统计行数
python doris_ops.py count event_data vehicle_gnss

# 数据采样
python doris_ops.py sample event_data --limit 3

# 执行 SQL
python doris_ops.py query "SELECT attributes['channel'] FROM event_data WHERE attributes IS NOT NULL LIMIT 3"

# 添加列
python doris_ops.py alter event_data add-column --column attributes --col-type "VARIANT NULL" --confirm

# 删除列
python doris_ops.py alter event_data drop-column --column old_col --confirm

# 修改列类型
python doris_ops.py alter event_data modify-column --column name --col-type "VARCHAR(512)" --confirm

# 修改表属性
python doris_ops.py alter event_data set-property --key compaction_policy --value time_series --confirm

# 最佳实践建议
python doris_ops.py advice event_data vehicle_gnss
```

## Parameters

| Param | Required | Notes |
|-------|----------|-------|
| command | yes | `tables` `exists` `ddl` `inspect` `count` `sample` `query` `alter` `advice` |
| `--schema` | no | 目标 schema，默认 config.ini 中设置 |
| `--partitions` | ddl only | 同时显示分区信息 |
| `--limit` | sample only | 采样行数，默认 5 |
| `--confirm` | alter only | 修改操作必须显式确认 |
| `--column` | alter column ops | 列名 |
| `--col-type` | alter add/modify | 列类型定义 |
| `--key` / `--value` | alter set-property | 属性键值 |

## Built-in Advisory Knowledge

`advice` 命令内置 Doris 最佳实践知识库：

**推荐开启:**
- `enable_unique_key_merge_on_write` — UNIQUE KEY 表必开，读性能显著提升
- `light_schema_change` — ALTER 秒级完成

**需要注意的冲突:**
- UNIQUE KEY + MoW vs DUPLICATE KEY — 建表时确定，不可更改
- `dynamic_partition` vs 手动分区管理 — 二选一
- `compaction_policy=time_series` vs 随机更新 — 时序追加用 time_series，随机更新用 size_based
- `in_memory=true` — 仅适用于极小维度表（<100MB）
- `replication_num=1` — 仅开发环境，生产必须 ≥3

## Reference Java Files

`reference/` 目录包含 3 个 Flink debug Java 文件，需要 Flink+Doris classpath 运行：
- `DebugSerialize.java` — SimpleMongoSerializer 测试
- `DebugSerializerWrapper.java` — DorisRecordSerializer 异常捕获
- `MongoDocParseFunction.java` — MongoDB CDC 记录预处理

## Config Structure

```ini
[doris]
host = HOST
port = 30930
user = USER
password = PASSWORD

[defaults]
schema = ods_mongo_magnolia_uat
```
