#!/usr/bin/env python3
"""Apache Doris table operations with best-practice advisory."""

import argparse
import configparser
import json
import os
import re
import sys

import mysql.connector

# ============================================================
# Doris Best Practices Knowledge Base
# ============================================================

PROPERTY_ADVICE = {
    "enable_unique_key_merge_on_write": {
        "applies_to": "UNIQUE",
        "recommend": True,
        "reason": "UNIQUE KEY 表强烈建议开启，读性能显著提升（Merge-on-Write 模型）",
        "conflict": None,
    },
    "light_schema_change": {
        "applies_to": "ALL",
        "recommend": True,
        "reason": "建议开启，ALTER TABLE ADD/DROP COLUMN 秒级完成，无需数据重写",
        "conflict": None,
    },
    "compaction_policy": {
        "applies_to": "ALL",
        "values": {
            "size_based": "默认策略，适合随机写入、OLAP 查询场景",
            "time_series": "时序数据优化，减少写放大，适合按时间追加写入的表",
        },
        "reason": "时序追加表用 time_series，随机更新表用 size_based",
        "conflict": None,
    },
    "replication_num": {
        "applies_to": "ALL",
        "values": {
            "1": "开发/测试环境（单节点）",
            "3": "生产环境（标准高可用）",
        },
        "reason": "生产环境必须 ≥3；开发环境可设为 1 节省资源",
        "conflict": None,
    },
    "enable_single_replica_compaction": {
        "applies_to": "ALL",
        "recommend": False,
        "reason": "仅在 replication_num≥2 时有效，单副本 compaction 后同步到其他副本。可降低 compaction CPU，但增加网络 IO",
        "conflict": "replication_num=1 时无意义",
    },
    "in_memory": {
        "applies_to": "ALL",
        "recommend": False,
        "reason": "仅适用于极小维度表（<100MB）。大表开启会 OOM 或被忽略",
        "conflict": None,
    },
    "storage_format": {
        "applies_to": "ALL",
        "recommend_value": "V2",
        "reason": "V2 是默认格式（2.0+），支持 BITMAP/HLL/VARIANT 等类型。V1 已废弃",
        "conflict": None,
    },
    "bloom_filter_columns": {
        "applies_to": "ALL",
        "reason": "适用于高基数列的等值查询加速（如 user_id, device_id）。低基数列（如 status）无效",
        "conflict": None,
    },
    "dynamic_partition.enable": {
        "applies_to": "ALL",
        "reason": "时序表自动创建/回收分区。必须配合 RANGE PARTITION 和 time_unit/start/end 使用",
        "conflict": "与手动 PARTITION 管理互斥，启用后不应手动 ADD/DROP PARTITION",
    },
    "enable_duplicate_without_keys_by_default": {
        "applies_to": "DUPLICATE",
        "recommend": False,
        "reason": "DUPLICATE 表可省略 KEY 定义，但会失去前缀索引优化。除非确认无排序需求，否则不建议",
        "conflict": None,
    },
}

MODEL_CONFLICTS = [
    {
        "desc": "UNIQUE KEY + Merge-on-Write vs DUPLICATE KEY",
        "rule": "二者是表模型级别的选择，建表时确定，不可更改。UNIQUE 适合有主键更新的场景，DUPLICATE 适合追加写入 + 明细查询。",
    },
    {
        "desc": "enable_unique_key_merge_on_write 仅对 UNIQUE KEY 表有效",
        "rule": "DUPLICATE/AGGREGATE 表设置此属性无效且会被忽略。",
    },
    {
        "desc": "dynamic_partition vs 手动分区管理",
        "rule": "启用 dynamic_partition 后，系统自动管理分区的创建与淘汰。手动 ADD/DROP PARTITION 可能与自动策略冲突。建议二选一。",
    },
    {
        "desc": "compaction_policy = time_series vs 随机更新模式",
        "rule": "time_series compaction 假设数据按时间顺序写入。如果表存在大量随机 UPDATE/DELETE，应使用 size_based。",
    },
    {
        "desc": "in_memory = true vs 大数据量表",
        "rule": "in_memory 仅缓存到 PageCache，不是真正的内存表。大表设置此属性无实际效果且浪费内存配额。",
    },
    {
        "desc": "replication_num = 1 vs enable_single_replica_compaction",
        "rule": "单副本时 enable_single_replica_compaction 无意义（无第二副本可同步）。",
    },
]


# ============================================================
# Infrastructure
# ============================================================

def load_config():
    ini = configparser.ConfigParser()
    cfg_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.ini")
    if not os.path.exists(cfg_path):
        print(f"[ERROR] config.ini not found at {cfg_path}", file=sys.stderr)
        print("  Copy config.ini.example → config.ini and fill in credentials.", file=sys.stderr)
        sys.exit(1)
    ini.read(cfg_path, encoding="utf-8")
    return ini


def get_conn(ini):
    return mysql.connector.connect(
        host=ini.get("doris", "host"),
        port=ini.getint("doris", "port"),
        user=ini.get("doris", "user"),
        password=ini.get("doris", "password"),
    )


def get_schema(args, ini):
    return getattr(args, "schema", None) or ini.get("defaults", "schema")


def print_table(headers, rows):
    if not rows:
        print("(no rows)")
        return
    widths = [len(h) for h in headers]
    str_rows = []
    for row in rows:
        sr = [str(v) if v is not None else "NULL" for v in row]
        str_rows.append(sr)
        for i, v in enumerate(sr):
            widths[i] = max(widths[i], len(v))
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*headers))
    print("  ".join("-" * w for w in widths))
    for sr in str_rows:
        print(fmt.format(*sr))


def truncate(s, maxlen=200):
    if s is None:
        return "NULL"
    s = str(s)
    return s[:maxlen] + "..." if len(s) > maxlen else s


def _parse_table_model(ddl_text):
    """Extract table model (UNIQUE/DUPLICATE/AGGREGATE) from DDL."""
    if not ddl_text:
        return "UNKNOWN"
    up = ddl_text.upper()
    if "UNIQUE KEY" in up:
        return "UNIQUE"
    if "DUPLICATE KEY" in up:
        return "DUPLICATE"
    if "AGGREGATE KEY" in up:
        return "AGGREGATE"
    return "UNKNOWN"


def _parse_properties(ddl_text):
    """Extract PROPERTIES block from DDL into dict."""
    props = {}
    if not ddl_text:
        return props
    m = re.search(r'PROPERTIES\s*\((.*?)\)\s*$', ddl_text, re.DOTALL | re.IGNORECASE)
    if not m:
        return props
    block = m.group(1)
    for pair in re.finditer(r'"([^"]+)"\s*=\s*"([^"]*)"', block):
        props[pair.group(1)] = pair.group(2)
    return props


def _parse_distributed(ddl_text):
    """Extract DISTRIBUTED BY info."""
    if not ddl_text:
        return None
    m = re.search(r'DISTRIBUTED BY HASH\s*\(([^)]+)\)\s*(BUCKETS\s+(\S+))?', ddl_text, re.IGNORECASE)
    if m:
        cols = m.group(1).replace('`', '').strip()
        buckets = m.group(3) if m.group(3) else "AUTO"
        return {"columns": cols, "buckets": buckets}
    return None


# ============================================================
# Subcommands
# ============================================================

def cmd_tables(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()
    cur.execute(
        "SELECT table_name, table_rows FROM information_schema.tables "
        "WHERE table_schema = %s ORDER BY table_name",
        (schema,)
    )
    rows = cur.fetchall()
    print_table(["TABLE_NAME", "ROWS"], rows)

    cur.execute(
        "SELECT SUM(table_rows), COUNT(*) FROM information_schema.tables "
        "WHERE table_schema = %s AND table_rows > 0",
        (schema,)
    )
    total = cur.fetchone()
    print(f"\nTotal: {len(rows)} tables, {int(total[0] or 0)} rows across {total[1] or 0} non-empty tables")
    cur.close()
    conn.close()


def cmd_exists(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()
    results = []
    for table in args.tables:
        cur.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
            (schema, table)
        )
        found = cur.fetchone()[0] > 0
        results.append((table, "YES" if found else "NO"))
    print_table(["TABLE", "EXISTS"], results)
    cur.close()
    conn.close()


def cmd_ddl(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()
    for table in args.tables:
        fqn = f"`{schema}`.`{table}`"
        try:
            cur.execute(f"SHOW CREATE TABLE {fqn}")
            row = cur.fetchone()
            if row:
                print(f"========== {table} ==========")
                print(row[1])
        except Exception as e:
            print(f"[ERROR] {table}: {e}", file=sys.stderr)
            continue

        if args.partitions:
            try:
                cur.execute(f"SHOW PARTITIONS FROM {fqn}")
                parts = cur.fetchall()
                col_names = [d[0] for d in cur.description]
                pn_idx = next((i for i, n in enumerate(col_names) if n.lower() == "partitionname"), None)
                rng_idx = next((i for i, n in enumerate(col_names) if n.lower() == "range"), None)
                if parts and pn_idx is not None:
                    print(f"\n  Partitions ({len(parts)}):")
                    for p in parts:
                        rng = f" | Range: {p[rng_idx]}" if rng_idx is not None else ""
                        print(f"    {p[pn_idx]}{rng}")
            except Exception as e:
                print(f"  [WARN] partitions: {e}", file=sys.stderr)
        print()
    cur.close()
    conn.close()


def cmd_inspect(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()

    for table in args.tables:
        fqn = f"`{schema}`.`{table}`"
        print(f"{'='*60}")
        print(f"  TABLE: {schema}.{table}")
        print(f"{'='*60}")

        # 1. DDL + model
        try:
            cur.execute(f"SHOW CREATE TABLE {fqn}")
            row = cur.fetchone()
            ddl_text = row[1] if row else ""
        except Exception as e:
            print(f"  [ERROR] Table not found: {e}", file=sys.stderr)
            continue

        model = _parse_table_model(ddl_text)
        print(f"\n  Model: {model} KEY")

        # 2. Columns
        cur.execute(
            "SELECT column_name, column_type, is_nullable, column_default, column_comment "
            "FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (schema, table)
        )
        cols = cur.fetchall()
        print(f"\n  Columns ({len(cols)}):")
        print_table(["COLUMN", "TYPE", "NULLABLE", "DEFAULT", "COMMENT"],
                     [(c[0], c[1], c[2], truncate(c[3], 30), truncate(c[4], 40)) for c in cols])

        # 3. Distribution
        dist = _parse_distributed(ddl_text)
        if dist:
            print(f"\n  Distribution: HASH({dist['columns']}) BUCKETS {dist['buckets']}")

        # 4. Partitions
        try:
            cur.execute(f"SHOW PARTITIONS FROM {fqn}")
            parts = cur.fetchall()
            col_names = [d[0] for d in cur.description]
            pn_idx = next((i for i, n in enumerate(col_names) if n.lower() == "partitionname"), None)
            rng_idx = next((i for i, n in enumerate(col_names) if n.lower() == "range"), None)
            bkt_idx = next((i for i, n in enumerate(col_names) if n.lower() in ("buckets", "bucketnum")), None)
            if parts:
                print(f"\n  Partitions ({len(parts)}):")
                for p in parts[:20]:
                    rng = f" Range: {p[rng_idx]}" if rng_idx is not None else ""
                    bkt = f" Buckets: {p[bkt_idx]}" if bkt_idx is not None else ""
                    name = p[pn_idx] if pn_idx is not None else "?"
                    print(f"    {name} |{rng}{bkt}")
                if len(parts) > 20:
                    print(f"    ... and {len(parts) - 20} more")
            else:
                print("\n  Partitions: (single partition / unpartitioned)")
        except Exception:
            pass

        # 5. Properties
        props = _parse_properties(ddl_text)
        if props:
            print(f"\n  Properties ({len(props)}):")
            for k, v in sorted(props.items()):
                print(f"    {k} = {v}")

        # 6. Row count
        try:
            cur.execute(f"SELECT COUNT(*) FROM {fqn}")
            cnt = cur.fetchone()[0]
            print(f"\n  Row count: {cnt:,}")
        except Exception:
            pass

        print()

    cur.close()
    conn.close()


def cmd_count(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()
    results = []
    for table in args.tables:
        try:
            cur.execute(f"SELECT COUNT(*) FROM `{schema}`.`{table}`")
            cnt = cur.fetchone()[0]
            results.append((table, cnt))
        except Exception as e:
            results.append((table, f"ERROR: {e}"))
    print_table(["TABLE", "COUNT"], results)
    cur.close()
    conn.close()


def cmd_sample(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()
    limit = args.limit or 5
    for table in args.tables:
        fqn = f"`{schema}`.`{table}`"
        try:
            cur.execute(f"SELECT * FROM {fqn} LIMIT {int(limit)}")
            rows = cur.fetchall()
            col_descs = [d[0] for d in cur.description]
            print(f"========== {table} (sample {len(rows)} rows) ==========")
            for i, row in enumerate(rows):
                print(f"--- Row {i+1} ---")
                for col, val in zip(col_descs, row):
                    print(f"  {col}: {truncate(val)}")
            print()
        except Exception as e:
            print(f"[ERROR] {table}: {e}", file=sys.stderr)
    cur.close()
    conn.close()


def cmd_query(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()
    try:
        cur.execute(f"USE `{schema}`")
    except Exception:
        pass
    try:
        cur.execute(args.sql)
        if cur.description:
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            trunc_rows = [tuple(truncate(v) for v in row) for row in rows]
            print_table(cols, trunc_rows)
            print(f"\n({len(rows)} rows)")
        else:
            print(f"[OK] Affected rows: {cur.rowcount}")
    except Exception as e:
        print(f"[ERROR] {e}", file=sys.stderr)
        sys.exit(1)
    cur.close()
    conn.close()


def cmd_alter(args, ini):
    if not args.confirm:
        print("[ERROR] --confirm required for ALTER operations", file=sys.stderr)
        sys.exit(1)

    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()
    fqn = f"`{schema}`.`{args.table}`"

    action = args.action

    if action == "add-column":
        if not args.column or not args.col_type:
            print("[ERROR] add-column requires --column and --col-type", file=sys.stderr)
            sys.exit(1)
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s",
            (schema, args.table)
        )
        existing = {r[0] for r in cur.fetchall()}
        if args.column in existing:
            print(f"[SKIP] Column '{args.column}' already exists")
        else:
            sql = f"ALTER TABLE {fqn} ADD COLUMN `{args.column}` {args.col_type}"
            print(f"  SQL: {sql}")
            cur.execute(sql)
            print("  [OK]")

    elif action == "drop-column":
        if not args.column:
            print("[ERROR] drop-column requires --column", file=sys.stderr)
            sys.exit(1)
        sql = f"ALTER TABLE {fqn} DROP COLUMN `{args.column}`"
        print(f"  SQL: {sql}")
        cur.execute(sql)
        print("  [OK]")

    elif action == "modify-column":
        if not args.column or not args.col_type:
            print("[ERROR] modify-column requires --column and --col-type", file=sys.stderr)
            sys.exit(1)
        sql = f"ALTER TABLE {fqn} MODIFY COLUMN `{args.column}` {args.col_type}"
        print(f"  SQL: {sql}")
        cur.execute(sql)
        print("  [OK]")

    elif action == "set-property":
        if not args.key or not args.value:
            print("[ERROR] set-property requires --key and --value", file=sys.stderr)
            sys.exit(1)
        sql = f'ALTER TABLE {fqn} SET ("{args.key}" = "{args.value}")'
        print(f"  SQL: {sql}")
        cur.execute(sql)
        print("  [OK]")

    else:
        print(f"[ERROR] Unknown action: {action}", file=sys.stderr)
        sys.exit(1)

    # Show result DDL
    try:
        cur.execute(f"SHOW CREATE TABLE {fqn}")
        row = cur.fetchone()
        if row:
            print(f"\nResult DDL:\n{row[1]}")
    except Exception:
        pass

    cur.close()
    conn.close()


def cmd_advice(args, ini):
    schema = get_schema(args, ini)
    conn = get_conn(ini)
    cur = conn.cursor()

    for table in args.tables:
        fqn = f"`{schema}`.`{table}`"
        try:
            cur.execute(f"SHOW CREATE TABLE {fqn}")
            row = cur.fetchone()
            ddl_text = row[1] if row else ""
        except Exception as e:
            print(f"[ERROR] {table}: {e}", file=sys.stderr)
            continue

        model = _parse_table_model(ddl_text)
        props = _parse_properties(ddl_text)

        print(f"{'='*60}")
        print(f"  ADVICE: {schema}.{table} ({model} KEY)")
        print(f"{'='*60}")

        findings = []

        # Check each known property
        for prop_name, info in PROPERTY_ADVICE.items():
            applies = info.get("applies_to", "ALL")
            if applies != "ALL" and applies != model:
                # Check if property is set but doesn't apply
                if prop_name in props:
                    findings.append(("WARN", prop_name,
                                     f"此属性仅适用于 {applies} KEY 表，当前表为 {model} KEY，设置无效"))
                continue

            if "recommend" in info:
                current = props.get(prop_name)
                expected = "true" if info["recommend"] else "false"
                if current is None:
                    pass  # Not set, use default
                elif current.lower() != expected:
                    tag = "WARN" if info["recommend"] else "INFO"
                    findings.append((tag, prop_name,
                                     f"当前={current}, 建议={'开启' if info['recommend'] else '关闭'}. {info['reason']}"))

            if "recommend_value" in info:
                current = props.get(prop_name)
                if current and current != info["recommend_value"]:
                    findings.append(("WARN", prop_name,
                                     f"当前={current}, 建议={info['recommend_value']}. {info['reason']}"))

        # UNIQUE KEY specific
        if model == "UNIQUE":
            mow = props.get("enable_unique_key_merge_on_write", "").lower()
            if mow != "true":
                findings.append(("RECOMMEND", "enable_unique_key_merge_on_write",
                                 "UNIQUE KEY 表强烈建议开启 Merge-on-Write，读性能大幅提升"))

        # light_schema_change
        lsc = props.get("light_schema_change", "").lower()
        if lsc != "true":
            findings.append(("RECOMMEND", "light_schema_change",
                             "建议开启，ALTER TABLE ADD/DROP COLUMN 可秒级完成"))

        # replication_num check
        rep = props.get("replication_num")
        if rep == "1":
            findings.append(("WARN", "replication_num",
                             "当前=1（单副本），生产环境必须 ≥3"))

        # compaction_policy vs table pattern
        cp = props.get("compaction_policy", "size_based")
        dyn = props.get("dynamic_partition.enable", "false").lower()
        if dyn == "true" and cp != "time_series":
            findings.append(("INFO", "compaction_policy",
                             f"启用了动态分区（时序表），建议将 compaction_policy 设为 time_series（当前={cp}）"))

        # dynamic_partition completeness
        if dyn == "true":
            required_dp = ["dynamic_partition.time_unit", "dynamic_partition.start", "dynamic_partition.end"]
            missing = [k for k in required_dp if k not in props]
            if missing:
                findings.append(("WARN", "dynamic_partition",
                                 f"动态分区已启用但缺少配置: {', '.join(missing)}"))

        # in_memory
        if props.get("in_memory", "false").lower() == "true":
            findings.append(("WARN", "in_memory",
                             "in_memory=true 仅适用于极小维度表（<100MB），大表请关闭"))

        # Print findings
        if findings:
            for tag, prop, msg in findings:
                print(f"  [{tag}] {prop}: {msg}")
        else:
            print("  [OK] 未发现明显配置问题")

        # Print applicable conflicts
        print(f"\n  通用冲突规则参考:")
        for c in MODEL_CONFLICTS:
            print(f"    - {c['desc']}")
            print(f"      {c['rule']}")

        print()

    cur.close()
    conn.close()


# ============================================================
# CLI
# ============================================================

def main():
    parser = argparse.ArgumentParser(description="Apache Doris table operations & advisory")
    parser.add_argument("--schema", help="Target schema (default: config.ini)")
    sub = parser.add_subparsers(dest="command", required=True)

    # tables
    sub.add_parser("tables", help="List all tables with row counts")

    # exists
    p_exists = sub.add_parser("exists", help="Check if table(s) exist")
    p_exists.add_argument("tables", nargs="+", help="Table names")

    # ddl
    p_ddl = sub.add_parser("ddl", help="Show CREATE TABLE DDL")
    p_ddl.add_argument("tables", nargs="+", help="Table names")
    p_ddl.add_argument("--partitions", action="store_true", help="Also show partitions")

    # inspect
    p_inspect = sub.add_parser("inspect", help="Full table inspection (columns, partitions, buckets, properties)")
    p_inspect.add_argument("tables", nargs="+", help="Table names")

    # count
    p_count = sub.add_parser("count", help="Count rows")
    p_count.add_argument("tables", nargs="+", help="Table names")

    # sample
    p_sample = sub.add_parser("sample", help="Sample rows")
    p_sample.add_argument("tables", nargs="+", help="Table names")
    p_sample.add_argument("--limit", type=int, default=5, help="Number of rows (default 5)")

    # query
    p_query = sub.add_parser("query", help="Execute SQL")
    p_query.add_argument("sql", help="SQL statement")

    # alter
    p_alter = sub.add_parser("alter", help="Alter table (requires --confirm)")
    p_alter.add_argument("table", help="Table name")
    p_alter.add_argument("action", choices=["add-column", "drop-column", "modify-column", "set-property"],
                         help="Alter action")
    p_alter.add_argument("--column", help="Column name (for column operations)")
    p_alter.add_argument("--col-type", help='Column type (e.g. "VARIANT NULL")')
    p_alter.add_argument("--key", help="Property key (for set-property)")
    p_alter.add_argument("--value", help="Property value (for set-property)")
    p_alter.add_argument("--confirm", action="store_true", help="Required safety flag")

    # advice
    p_advice = sub.add_parser("advice", help="Best-practice recommendations for table(s)")
    p_advice.add_argument("tables", nargs="+", help="Table names")

    args = parser.parse_args()
    ini = load_config()

    cmds = {
        "tables": cmd_tables, "exists": cmd_exists, "ddl": cmd_ddl,
        "inspect": cmd_inspect, "count": cmd_count, "sample": cmd_sample,
        "query": cmd_query, "alter": cmd_alter, "advice": cmd_advice,
    }
    cmds[args.command](args, ini)


if __name__ == "__main__":
    main()
