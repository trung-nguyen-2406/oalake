"""Harness đo benchmark cho E1..E6. Mỗi lần đo ghi 1 dòng vào lake.meta.bench_results
và lưu plan vào gs://BUCKET/experiments/plans/<exp>/<variant>.txt

  tools/submit.sh e1 bench.py -- --exp e1 --reps 3
  tools/submit.sh e2 bench.py -- --exp e2 --reps 3
  tools/submit.sh e3-x4 bench.py --executors 4 -- --exp e3 --reps 3      (lặp lại với 2 và 1)
  tools/submit.sh e4 bench.py -- --exp e4 --reps 3
  tools/submit.sh e5 bench.py -- --exp e5 --reps 3
  tools/submit.sh e6-clean bench.py -- --exp e6 --variant clean --reps 2
  tools/submit.sh e6-early bench.py -- --exp e6 --variant fault_early --reps 1   (+ tools/chaos.sh e6-early <delay>)
  tools/submit.sh e6-late  bench.py -- --exp e6 --variant fault_late  --reps 1   (+ tools/chaos.sh e6-late <delay>)

Nguyên tắc đo: mọi biến thể chạy cùng dữ liệu, cùng số executor; chạy xoay vòng (rep1: v1,v2,..; rep2: v1,v2,..)
để nhiễu chia đều; kết quả mỗi biến thể được so checksum để chắc chắn tương đương.
"""
import argparse
import json
import time

from common import EXP, explain_text, final_plan, get_spark, rest, w1_sql, wait_for_executors, write_text

RESULT_SCHEMA = (
    "exp STRING, variant STRING, rep INT, executors INT, wall_s DOUBLE, out_rows BIGINT, checksum BIGINT, "
    "shuffle_read_mb DOUBLE, shuffle_write_mb DOUBLE, spill_mem_mb DOUBLE, spill_disk_mb DOUBLE, "
    "input_mb DOUBLE, input_records BIGINT, exec_run_s DOUBLE, n_tasks INT, failed_tasks INT, "
    "retried_stages INT, peak_heap_mb DOUBLE, task_p50_s DOUBLE, task_p95_s DOUBLE, task_max_s DOUBLE, "
    "task_read_p50_mb DOUBLE, task_read_max_mb DOUBLE, join_ops STRING, n_exchange INT, conf STRING, "
    "app_id STRING, ts STRING")

# Giá trị mặc định được đặt lại trước MỖI lần đo để cấu hình của biến thể trước không rò sang biến thể sau.
DEFAULTS = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64MB",
    "spark.sql.autoBroadcastJoinThreshold": "10485760",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "10485760",
    "spark.sql.shuffle.partitions": "200",
    "spark.sql.sources.v2.bucketing.enabled": "false",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
    "spark.sql.requireAllClusterKeysForCoPartition": "true",
    "spark.sql.iceberg.planning.preserve-data-grouping": "false",
}
NO_AQE = {"spark.sql.adaptive.enabled": "false"}
NO_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"}
SPJ = {  # storage-partitioned join: dùng layout bucket của Iceberg để bỏ shuffle
    "spark.sql.sources.v2.bucketing.enabled": "true",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
    "spark.sql.requireAllClusterKeysForCoPartition": "false",
    "spark.sql.iceberg.planning.preserve-data-grouping": "true",
}
MB = 1024.0 * 1024.0
S, L = "lake.silver", "lake.layouts"


def checksum_sql(inner, cols):
    """Bọc truy vấn để kết quả về driver chỉ 1 dòng: số dòng + checksum không phụ thuộc thứ tự."""
    return (f"SELECT count(*) AS out_rows, coalesce(sum(pmod(xxhash64({', '.join(cols)}), 1000000007)), 0) AS checksum "
            f"FROM ({inner}) q")


# ----------------------------------------------------------------------------------------------- workloads
def affil_sql(hint, join="JOIN", left=f"{S}.work_authorships"):
    """Fact (authorship) x dimension (institutions): số authorship và số tác giả theo quốc gia/loại tổ chức."""
    return f"""
    SELECT {hint} i.country_code, i.type AS institution_type,
           count(*) AS n_authorships, count(DISTINCT a.author_id) AS n_authors
    FROM {left} a {join} {S}.institutions i ON a.first_institution_id = i.institution_id
    GROUP BY i.country_code, i.type"""


AFFIL_COLS = ["country_code", "institution_type", "n_authorships", "n_authors"]


def profile_sql(hint, wt, wi):
    """Big x big: hồ sơ chủ đề của từng tổ chức = work_topics JOIN work_institutions theo work_id."""
    return f"""
    SELECT {hint} wt.topic_id, wi.institution_id, count(*) AS n_works
    FROM {wt} wt JOIN {wi} wi ON wt.work_id = wi.work_id
    GROUP BY wt.topic_id, wi.institution_id"""


PROFILE_COLS = ["topic_id", "institution_id", "n_works"]
W1_COLS = ["year", "field_name", "country_code", "n_works"]


def variants_e1():
    return [
        # (a) fact x dimension nhỏ: broadcast hợp lệ
        ("a_broadcast", affil_sql("/*+ BROADCAST(i) */"), AFFIL_COLS, {**NO_AQE}),
        ("a_sortmerge", affil_sql("/*+ MERGE(i) */"), AFFIL_COLS, {**NO_AQE, **NO_BROADCAST}),
        ("a_shufflehash", affil_sql("/*+ SHUFFLE_HASH(i) */"), AFFIL_COLS, {**NO_AQE, **NO_BROADCAST}),
        ("a_default_aqe", affil_sql(""), AFFIL_COLS, {}),
        # (b) big x big: broadcast KHÔNG hợp lệ (cả hai phía >> 10 MB); thay thế = bảng bucket sẵn (SPJ)
        ("b_sortmerge", profile_sql("/*+ MERGE(wi) */", f"{L}.wt_flat", f"{L}.wi_flat"), PROFILE_COLS,
         {**NO_AQE, **NO_BROADCAST}),
        ("b_shufflehash", profile_sql("/*+ SHUFFLE_HASH(wi) */", f"{L}.wt_flat", f"{L}.wi_flat"), PROFILE_COLS,
         {**NO_AQE, **NO_BROADCAST}),
        ("b_spj_bucketed", profile_sql("", f"{L}.wt_bkt", f"{L}.wi_bkt"), PROFILE_COLS,
         {**NO_AQE, **NO_BROADCAST, **SPJ}),
        ("b_default_aqe", profile_sql("", f"{L}.wt_flat", f"{L}.wi_flat"), PROFILE_COLS, {}),
    ]


def variants_e2():
    return [(f"tier_le_{k}", w1_sql(k), W1_COLS, {}) for k in (1, 2, 3)]


def variants_e3(n_exec):
    return [(f"exec_{n_exec}", w1_sql(3), W1_COLS, {})]


def variants_e4():
    left = affil_sql("/*+ MERGE(i) */", "LEFT JOIN")
    salted = f"""(SELECT author_id,
                         coalesce(first_institution_id, -1 - pmod(xxhash64(work_id, author_seq), 1000)) AS first_institution_id
                  FROM {S}.work_authorships)"""
    split = f"""
    SELECT country_code, institution_type, count(*) AS n_authorships, count(DISTINCT author_id) AS n_authors
    FROM (
      SELECT /*+ MERGE(i) */ i.country_code, i.type AS institution_type, a.author_id
      FROM (SELECT author_id, first_institution_id FROM {S}.work_authorships
            WHERE first_institution_id IS NOT NULL) a
      LEFT JOIN {S}.institutions i ON a.first_institution_id = i.institution_id
      UNION ALL
      SELECT CAST(NULL AS STRING), CAST(NULL AS STRING), author_id
      FROM {S}.work_authorships WHERE first_institution_id IS NULL
    ) u GROUP BY country_code, institution_type"""
    aqe = {"spark.sql.adaptive.enabled": "true", **NO_BROADCAST,
           "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "64MB"}
    return [
        ("v0_smj_no_aqe", left, AFFIL_COLS, {**NO_AQE, **NO_BROADCAST}),
        ("v1_aqe_skew_off", left, AFFIL_COLS, {**aqe, "spark.sql.adaptive.skewJoin.enabled": "false"}),
        ("v2_aqe_skew_on", left, AFFIL_COLS, {**aqe, "spark.sql.adaptive.skewJoin.enabled": "true"}),
        ("v3_salt_null_keys", affil_sql("/*+ MERGE(i) */", "LEFT JOIN", salted), AFFIL_COLS,
         {**NO_AQE, **NO_BROADCAST}),
        ("v4_split_null_union", split, AFFIL_COLS, {**NO_AQE, **NO_BROADCAST}),
        ("v5_broadcast", affil_sql("/*+ BROADCAST(i) */", "LEFT JOIN"), AFFIL_COLS, {**NO_AQE}),
    ]


def variants_e5():
    def scan(t, where):
        return (f"SELECT type, count(*) AS n, sum(cited_by_count) AS c FROM {L}.{t} {where} GROUP BY type",
                ["type", "n", "c"])

    def join(t):
        return (f"""SELECT wt.topic_id, count(*) AS n FROM {L}.{t} w JOIN {L}.wt_flat wt ON wt.work_id = w.work_id
                    WHERE w.publication_year BETWEEN 2020 AND 2022 GROUP BY wt.topic_id""", ["topic_id", "n"])

    flt = "WHERE publication_year BETWEEN 2020 AND 2022"
    out = []
    for t in ("works_flat", "works_by_year"):
        out.append((f"p1a_filter_scan__{t}", *scan(t, flt), {}))
        out.append((f"p1b_filter_join__{t}", *join(t), {}))
        out.append((f"p1c_full_scan__{t}", *scan(t, ""), {}))
    out.append(("p2_join__flat_smj", profile_sql("/*+ MERGE(wi) */", f"{L}.wt_flat", f"{L}.wi_flat"), PROFILE_COLS,
                {**NO_AQE, **NO_BROADCAST}))
    out.append(("p2_join__bucket_spj", profile_sql("", f"{L}.wt_bkt", f"{L}.wi_bkt"), PROFILE_COLS,
                {**NO_AQE, **NO_BROADCAST, **SPJ}))
    return out


def variants_e6(variant):
    return [(variant, w1_sql(3), W1_COLS, {})]


# ----------------------------------------------------------------------------------------------- đo
def stage_metrics(spark, label):
    out = dict(shuffle_read_mb=None, shuffle_write_mb=None, spill_mem_mb=None, spill_disk_mb=None, input_mb=None,
               input_records=None, exec_run_s=None, n_tasks=None, failed_tasks=None, retried_stages=None,
               peak_heap_mb=None, task_p50_s=None, task_p95_s=None, task_max_s=None,
               task_read_p50_mb=None, task_read_max_mb=None)
    try:
        jobs = [j for j in rest(spark, "/jobs") if j.get("jobGroup") == label]
        sids = {s for j in jobs for s in j.get("stageIds", [])}
        stages = [s for s in rest(spark, "/stages")
                  if s.get("stageId") in sids and s.get("status") in ("COMPLETE", "FAILED")]
        if not stages:
            return out

        def tot(k):
            return float(sum(s.get(k, 0) or 0 for s in stages))

        out.update(
            shuffle_read_mb=tot("shuffleReadBytes") / MB, shuffle_write_mb=tot("shuffleWriteBytes") / MB,
            spill_mem_mb=tot("memoryBytesSpilled") / MB, spill_disk_mb=tot("diskBytesSpilled") / MB,
            input_mb=tot("inputBytes") / MB, input_records=int(tot("inputRecords")),
            exec_run_s=tot("executorRunTime") / 1000.0,
            n_tasks=int(tot("numCompleteTasks")),
            failed_tasks=int(tot("numFailedTasks") + tot("numKilledTasks")),
            retried_stages=sum(1 for s in stages if (s.get("attemptId", 0) or 0) > 0),
        )
        heaps = [(s.get("peakExecutorMetrics") or {}).get("JVMHeapMemory", 0) for s in stages]
        if any(heaps):
            out["peak_heap_mb"] = max(heaps) / MB
        # Stage đọc shuffle nhiều nhất = stage join/aggregate chính -> phân bố thời gian task cho thấy skew.
        js = max(stages, key=lambda s: (s.get("shuffleReadBytes", 0) or 0, s.get("executorRunTime", 0) or 0))
        q = rest(spark, f"/stages/{js['stageId']}/{js.get('attemptId', 0)}/taskSummary?quantiles=0.5,0.95,1.0")
        rt = q.get("executorRunTime") or []
        rb = (q.get("shuffleReadMetrics") or {}).get("readBytes") or []
        if len(rt) == 3:
            out.update(task_p50_s=rt[0] / 1000.0, task_p95_s=rt[1] / 1000.0, task_max_s=rt[2] / 1000.0)
        if len(rb) == 3:
            out.update(task_read_p50_mb=rb[0] / MB, task_read_max_mb=rb[2] / MB)
    except Exception as e:  # noqa: BLE001 - không để lỗi thu metric làm hỏng lần đo
        print(f"WARN không lấy được stage metrics cho {label}: {e}")
    return out


def measure(spark, exp, variant, rep, sql, cols, conf, n_exec, table="lake.meta.bench_results"):
    sc = spark.sparkContext
    applied = {**DEFAULTS, **conf}
    for k, v in applied.items():
        spark.conf.set(k, v)
    label = f"{exp}|{variant}|rep{rep}"
    sc.setJobGroup(label, label)
    df = spark.sql(checksum_sql(sql, cols))
    pre = explain_text(df)
    t0 = time.time()
    row = df.collect()[0]
    wall = time.time() - t0
    post = final_plan(df)
    sc.setJobGroup("bookkeeping", "bookkeeping")
    time.sleep(3)  # chờ listener bus cập nhật REST API
    m = stage_metrics(spark, label)

    # Với AQE, chuỗi plan gồm cả "Final Plan" lẫn "Initial Plan": chỉ đếm toán tử trong plan cuối.
    cut = post.find("== Initial Plan ==")
    final = post[:cut] if cut >= 0 else post
    joins = {k: final.count(k) for k in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin",
                                         "BroadcastNestedLoopJoin")}
    join_ops = ",".join(f"{k}x{v}" for k, v in joins.items() if v)
    n_exch = final.count("Exchange hashpartitioning")
    if rep == 1:
        write_text(spark, f"{EXP}/plans/{exp}/{variant}.txt",
                   f"-- {label}\n-- conf khác mặc định: {json.dumps(conf)}\n{sql}\n\n"
                   f"== PLAN TRƯỚC KHI CHẠY (formatted) ==\n{pre}\n\n== PLAN THỰC THI CUỐI ==\n{post}\n")
    rec = (exp, variant, rep, n_exec, float(wall), int(row["out_rows"]), int(row["checksum"]),
           m["shuffle_read_mb"], m["shuffle_write_mb"], m["spill_mem_mb"], m["spill_disk_mb"],
           m["input_mb"], m["input_records"], m["exec_run_s"], m["n_tasks"], m["failed_tasks"],
           m["retried_stages"], m["peak_heap_mb"], m["task_p50_s"], m["task_p95_s"], m["task_max_s"],
           m["task_read_p50_mb"], m["task_read_max_mb"], join_ops, n_exch, json.dumps(conf),
           sc.applicationId, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.createDataFrame([rec], RESULT_SCHEMA).writeTo(table).append()
    print(f"RESULT {label:<44} wall={wall:8.1f}s rows={row['out_rows']:>10} checksum={row['checksum']} "
          f"shuffleR={m['shuffle_read_mb'] or 0:9.0f}MB spill={m['spill_disk_mb'] or 0:7.0f}MB "
          f"task p50/max={m['task_p50_s']}/{m['task_max_s']}s joins={join_ops} exch={n_exch}", flush=True)
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--exp", required=True, choices=["e1", "e2", "e3", "e4", "e5", "e6"])
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--variant", default="clean", help="chỉ dùng cho e6: clean | fault_early | fault_late")
    ap.add_argument("--table", default="lake.meta.bench_results",
                    help="bảng ghi kết quả; e2e_check.sh dùng lake.meta.bench_smoke để không lẫn số thật")
    ap.add_argument("--only", default="", help="chỉ chạy các biến thể có tên chứa chuỗi này (ngăn bằng dấu phẩy)")
    args = ap.parse_args()

    spark = get_spark(f"bench-{args.exp}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {args.table} ({RESULT_SCHEMA}) USING iceberg")
    n_exec = wait_for_executors(spark)
    print(f"executors={n_exec} app={spark.sparkContext.applicationId}")

    variants = {"e1": variants_e1, "e2": variants_e2, "e4": variants_e4, "e5": variants_e5}.get(args.exp)
    if args.exp == "e3":
        vs = variants_e3(n_exec)
    elif args.exp == "e6":
        vs = variants_e6(args.variant)
    else:
        vs = variants()
    if args.only:
        keys = [k for k in args.only.split(",") if k]
        vs = [v for v in vs if any(k in v[0] for k in keys)]
    print("biến thể:", [v[0] for v in vs])

    # Làm nóng JVM/catalog, không tính vào kết quả.
    spark.sparkContext.setJobGroup("warmup", "warmup")
    spark.sql(f"SELECT count(*) FROM {S}.institutions i JOIN {S}.topics t ON i.institution_id = t.topic_id").collect()
    spark.sql(f"SELECT tier, count(*) FROM {S}.work_topics GROUP BY tier").collect()

    recs = []
    for rep in range(1, args.reps + 1):
        for name, sql, cols, conf in vs:
            if args.exp == "e6" and args.variant.startswith("fault"):
                print("E6_FAULT_WINDOW_START", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), flush=True)
            recs.append(measure(spark, args.exp, name, rep, sql, cols, conf, n_exec, args.table))

    if args.exp == "e6":
        print("== EXECUTORS (kể cả đã chết) ==")
        for e in rest(spark, "/allexecutors"):
            if e.get("id") == "driver":
                continue
            print(f"  id={e.get('id')} active={e.get('isActive')} add={e.get('addTime')} "
                  f"remove={e.get('removeTime')} reason={e.get('removeReason')} "
                  f"tasks={e.get('totalTasks')} failed={e.get('failedTasks')}")

    # Tóm tắt: trung vị theo biến thể + kiểm tra tương đương kết quả.
    print("== SUMMARY (median theo biến thể) ==")
    by = {}
    for r in recs:
        by.setdefault(r[1], []).append(r)
    for name, rs in by.items():
        walls = sorted(r[4] for r in rs)
        med = walls[len(walls) // 2]
        sums = {(r[5], r[6]) for r in rs}
        print(f"{name:<34} median={med:8.1f}s min={walls[0]:8.1f}s max={walls[-1]:8.1f}s "
              f"n={len(rs)} checksum_stable={len(sums) == 1} out_rows={rs[0][5]} checksum={rs[0][6]}")
    print("BENCH OK")
    spark.stop()


if __name__ == "__main__":
    main()
