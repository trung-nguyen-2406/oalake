-- Bảng số liệu cho báo cáo (bước R2). Chạy: tools/trino.sh -f sql/report_tables.sql > experiments/results/report_tables.txt
-- Mọi con số trong báo cáo và slide phải lấy từ file kết quả này hoặc từ experiments/results/*.csv.

-- T0: tương đương kết quả. Mỗi nhóm biến thể cùng trả lời một câu hỏi phải có đúng 1 checksum (ok = true).
SELECT exp, grp, count(DISTINCT checksum) AS distinct_checksums, count(DISTINCT checksum) = 1 AS ok FROM (
  SELECT exp, checksum, CASE
           WHEN exp = 'e1' THEN substr(variant, 1, 1)
           WHEN exp = 'e5' THEN split_part(variant, '__', 1)
           WHEN exp IN ('e3', 'e4', 'e6') THEN 'all'
           ELSE variant END AS grp
  FROM lake.meta.bench_results) t
GROUP BY 1, 2 ORDER BY 1, 2;

-- T0b: W1 trên tier 3 phải cho cùng checksum ở E2 (tier_le_3), E3 và E6.
SELECT count(DISTINCT checksum) AS distinct_checksums, count(DISTINCT checksum) = 1 AS ok
FROM lake.meta.bench_results WHERE exp IN ('e3', 'e6') OR (exp = 'e2' AND variant = 'tier_le_3');

-- T1 (E1): chiến lược join
SELECT variant, max(join_ops) AS join_ops, max(n_exchange) AS n_exchange, count(*) AS runs,
       round(approx_percentile(wall_s, 0.5), 1) AS median_s, round(min(wall_s), 1) AS min_s, round(max(wall_s), 1) AS max_s,
       round(avg(shuffle_write_mb)) AS shuffle_write_mb, round(avg(shuffle_read_mb)) AS shuffle_read_mb,
       round(avg(spill_disk_mb)) AS spill_disk_mb, round(max(peak_heap_mb)) AS peak_heap_mb
FROM lake.meta.bench_results WHERE exp = 'e1' GROUP BY 1 ORDER BY 1;

-- T2 (E2): quy mô dữ liệu
WITH m AS (SELECT variant, approx_percentile(wall_s, 0.5) AS t, min(wall_s) AS tmin, max(wall_s) AS tmax,
                  avg(input_records) AS recs, avg(input_mb) AS input_mb,
                  avg(shuffle_write_mb) AS sw, avg(spill_disk_mb) AS spill
           FROM lake.meta.bench_results WHERE exp = 'e2' GROUP BY 1)
SELECT variant, round(t, 1) AS median_s, round(tmin, 1) AS min_s, round(tmax, 1) AS max_s,
       round(recs) AS input_records, round(input_mb) AS input_mb,
       round(sw) AS shuffle_write_mb, round(spill) AS spill_disk_mb,
       round(recs / (SELECT recs FROM m WHERE variant = 'tier_le_1'), 2) AS data_ratio,
       round(t / (SELECT t FROM m WHERE variant = 'tier_le_1'), 2) AS time_ratio,
       round(recs / t) AS records_per_s
FROM m ORDER BY variant;

-- T3 (E3): scale-out. speedup = T(1)/T(p); efficiency = speedup/p; core_utilization = tổng thời gian task / (wall x số core)
WITH m AS (SELECT executors, approx_percentile(wall_s, 0.5) AS t, min(wall_s) AS tmin, max(wall_s) AS tmax,
                  avg(input_records) AS recs, avg(exec_run_s) AS run_s,
                  avg(shuffle_read_mb) AS sr, avg(spill_disk_mb) AS spill
           FROM lake.meta.bench_results WHERE exp = 'e3' GROUP BY 1)
SELECT executors, executors * 2 AS task_slots, round(t, 1) AS median_s, round(tmin, 1) AS min_s, round(tmax, 1) AS max_s,
       round((SELECT t FROM m WHERE executors = 1) / t, 2) AS speedup,
       round((SELECT t FROM m WHERE executors = 1) / t / executors, 2) AS efficiency,
       round(recs / t) AS records_per_s,
       round(run_s / (t * executors * 2), 2) AS core_utilization,
       round(sr) AS shuffle_read_mb, round(spill) AS spill_disk_mb
FROM m ORDER BY executors;

-- T4 (E4): skew. task_max_over_p50 lớn = một task gánh partition lệch.
SELECT variant, max(join_ops) AS join_ops, round(approx_percentile(wall_s, 0.5), 1) AS median_s,
       round(avg(task_p50_s), 1) AS task_p50_s, round(avg(task_p95_s), 1) AS task_p95_s, round(avg(task_max_s), 1) AS task_max_s,
       round(avg(task_max_s) / nullif(avg(task_p50_s), 0), 1) AS task_max_over_p50,
       round(avg(task_read_p50_mb), 1) AS task_read_p50_mb, round(avg(task_read_max_mb), 1) AS task_read_max_mb,
       round(avg(shuffle_write_mb)) AS shuffle_write_mb, round(avg(spill_disk_mb)) AS spill_disk_mb,
       round(avg(input_records)) AS input_records, round(avg(n_tasks)) AS n_tasks
FROM lake.meta.bench_results WHERE exp = 'e4' GROUP BY 1 ORDER BY 1;

-- T5a (E5): partitioning. input_records = số dòng thực sự đọc (bằng chứng pruning).
SELECT variant, round(approx_percentile(wall_s, 0.5), 1) AS median_s,
       round(avg(input_records)) AS input_records, round(avg(input_mb)) AS input_mb, round(avg(n_tasks)) AS n_tasks,
       round(avg(shuffle_write_mb)) AS shuffle_write_mb, max(join_ops) AS join_ops, max(n_exchange) AS n_exchange
FROM lake.meta.bench_results WHERE exp = 'e5' GROUP BY 1 ORDER BY 1;

-- T5b (E5): số file và kích thước từng layout
SELECT * FROM lake.meta.layout_stats ORDER BY layout;

-- T6 (E6): từng lần chạy, không lấy trung vị
SELECT variant, rep, round(wall_s, 1) AS wall_s, n_tasks, failed_tasks, retried_stages,
       round(shuffle_write_mb) AS shuffle_write_mb, out_rows, checksum, app_id, ts
FROM lake.meta.bench_results WHERE exp = 'e6' ORDER BY ts;

-- T7: khoá lệch (đầu ra của skew_profile.py)
SELECT table_name, key_name, n_rows, n_distinct, round(null_share, 4) AS null_share, round(top1_share, 4) AS top1_share,
       round(top10_share, 4) AS top10_share, round(max_over_median, 1) AS max_over_median
FROM lake.meta.skew_summary ORDER BY max_over_median DESC;

SELECT * FROM lake.meta.inst_per_work_dist ORDER BY max_k;

-- T8: quy mô từng lớp (số file, số dòng, GB Parquet)
SELECT 'bronze.works' AS tbl, count(*) AS files, sum(record_count) AS n_rows, round(sum(file_size_in_bytes) / 1e9, 2) AS gb FROM lake.bronze."works$files"
UNION ALL SELECT 'silver.works', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."works$files"
UNION ALL SELECT 'silver.work_topics', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."work_topics$files"
UNION ALL SELECT 'silver.work_authorships', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."work_authorships$files"
UNION ALL SELECT 'silver.authorship_institutions', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."authorship_institutions$files"
UNION ALL SELECT 'silver.work_institutions', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."work_institutions$files"
UNION ALL SELECT 'silver.work_countries', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."work_countries$files"
UNION ALL SELECT 'silver.work_references', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."work_references$files"
UNION ALL SELECT 'silver.institutions', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."institutions$files"
UNION ALL SELECT 'silver.topics', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."topics$files"
UNION ALL SELECT 'silver.sources', count(*), sum(record_count), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."sources$files";

-- T9: số work theo tier (tập con lồng nhau của E2)
SELECT tier, count(*) AS n_works FROM lake.silver.works GROUP BY 1 ORDER BY 1;

-- T10: tóm tắt mạng hợp tác tổ chức (phân tích graph-like)
SELECT count(*) AS edges, sum(n_works) AS total_weight, max(n_works) AS max_edge_weight FROM lake.gold.inst_collab_edges;
SELECT count(*) AS nodes, approx_percentile(degree, 0.5) AS median_degree, approx_percentile(degree, 0.99) AS p99_degree,
       max(degree) AS max_degree, round(avg(share_foreign_partners), 3) AS avg_share_foreign_partners
FROM lake.gold.inst_collab_degree;
SELECT institution_name, country_code, degree, strength, round(share_foreign_partners, 3) AS share_foreign_partners
FROM lake.gold.inst_collab_degree ORDER BY degree DESC LIMIT 10;
