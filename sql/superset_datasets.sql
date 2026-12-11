-- Virtual dataset cho Superset. Cách dùng: SQL Lab -> dán TỪNG truy vấn -> Run -> Save -> Save dataset, đặt đúng tên ghi ở dòng "-- name:".
-- Các bảng gold khác đăng ký thẳng bằng Datasets -> + Dataset (không cần SQL).

-- name: v_citation_hist      (nhãn bucket có số thứ tự đứng trước để trục X xếp đúng)
SELECT period, concat(CAST(bucket_order AS varchar), '. ', citation_bucket) AS bucket, n_works
FROM lake.gold.citation_hist;

-- name: v_oa_share           (thị phần từng oa_status trong mỗi năm)
SELECT year, oa_status, n_works,
       CAST(n_works AS double) / sum(n_works) OVER (PARTITION BY year) AS share
FROM lake.gold.oa_by_year;
 
-- name: v_source_type_share  (thị phần loại nguồn xuất bản trong mỗi năm)
SELECT year, source_type, sum(n_works) AS n_works,
       CAST(sum(n_works) AS double) / sum(sum(n_works)) OVER (PARTITION BY year) AS share
FROM lake.gold.source_type_by_year GROUP BY year, source_type;

-- name: v_country_collab_top15   (ma trận đối xứng 15 quốc gia nhiều công bố nhất, 2020-2024)
WITH top AS (SELECT country_code FROM lake.gold.output_by_country_year
             WHERE year BETWEEN 2020 AND 2024 GROUP BY 1 ORDER BY sum(n_works) DESC LIMIT 15),
     e AS (SELECT country_a AS x, country_b AS y, n_works FROM lake.gold.country_collab WHERE year BETWEEN 2020 AND 2024
           UNION ALL
           SELECT country_b, country_a, n_works FROM lake.gold.country_collab WHERE year BETWEEN 2020 AND 2024)
SELECT e.x AS country_x, e.y AS country_y, sum(e.n_works) AS n_works
FROM e WHERE e.x IN (SELECT country_code FROM top) AND e.y IN (SELECT country_code FROM top)
GROUP BY 1, 2;

-- name: v_field_country_top12    (kết quả W1: field x 12 quốc gia đứng đầu, 2020-2024; chỉ số chuyên môn hoá)
WITH top AS (SELECT country_code FROM lake.gold.field_country_year
             WHERE year BETWEEN 2020 AND 2024 GROUP BY 1 ORDER BY sum(n_works) DESC LIMIT 12),
     c AS (SELECT country_code, field_name, sum(n_works) AS n FROM lake.gold.field_country_year
           WHERE year BETWEEN 2020 AND 2024 AND country_code IN (SELECT country_code FROM top) GROUP BY 1, 2),
     w AS (SELECT field_name, sum(n_works) AS n FROM lake.gold.field_country_year
           WHERE year BETWEEN 2020 AND 2024 GROUP BY 1)
SELECT c.country_code, c.field_name, c.n AS n_works,
       (CAST(c.n AS double) / sum(c.n) OVER (PARTITION BY c.country_code))
         / (CAST(w.n AS double) / (SELECT sum(n) FROM w)) AS specialization
FROM c JOIN w ON w.field_name = c.field_name;

-- name: v_bench_median           (trung vị thời gian chạy theo thí nghiệm / biến thể)
SELECT exp, variant, executors, count(*) AS runs,
       approx_percentile(wall_s, 0.5) AS median_s, min(wall_s) AS min_s, max(wall_s) AS max_s,
       avg(shuffle_write_mb) AS shuffle_write_mb, avg(spill_disk_mb) AS spill_disk_mb,
       avg(task_max_s) AS task_max_s, avg(task_p50_s) AS task_p50_s,
       max(join_ops) AS join_ops, max(n_exchange) AS n_exchange
FROM lake.meta.bench_results GROUP BY 1, 2, 3;

-- name: v_skew                   (độ lệch từng khoá join: partition lớn nhất / trung vị)
SELECT concat(table_name, '.', key_name) AS join_key, null_share, top1_share, top10_share, max_over_median
FROM lake.meta.skew_summary;
