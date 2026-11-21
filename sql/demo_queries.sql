-- Truy vấn tương tác cho buổi demo (chạy trong Superset SQL Lab hoặc tools/trino.sh "...").
-- Đều quét bảng silver (không phải bảng tổng hợp sẵn) để cho thấy serving layer join được dữ liệu lớn.

-- D1: 15 tổ chức Việt Nam có nhiều công bố nhất 2020-2024 trong subset
SELECT i.display_name, count(*) AS n_works, sum(w.cited_by_count) AS citations
FROM lake.silver.work_institutions wi
JOIN lake.silver.institutions i ON i.institution_id = wi.institution_id
JOIN lake.silver.works w ON w.work_id = wi.work_id
WHERE i.country_code = 'VN' AND w.publication_year BETWEEN 2020 AND 2024
GROUP BY 1 ORDER BY 2 DESC LIMIT 15;

-- D2: quốc gia hợp tác nhiều nhất với Việt Nam theo năm
SELECT year, CASE WHEN country_a = 'VN' THEN country_b ELSE country_a END AS partner, n_works
FROM lake.gold.country_collab
WHERE (country_a = 'VN' OR country_b = 'VN') AND year >= 2018
ORDER BY year DESC, n_works DESC LIMIT 40;

-- D3: field mạnh nhất của một quốc gia so với thế giới (chỉ số chuyên môn hoá = thị phần field / thị phần chung)
WITH c AS (SELECT field_name, sum(n_works) AS n FROM lake.gold.field_country_year
           WHERE country_code = 'VN' AND year BETWEEN 2020 AND 2024 GROUP BY 1),
     w AS (SELECT field_name, sum(n_works) AS n FROM lake.gold.field_country_year
           WHERE year BETWEEN 2020 AND 2024 GROUP BY 1)
SELECT c.field_name, c.n AS vn_works,
       round((CAST(c.n AS double) / (SELECT sum(n) FROM c)) / (CAST(w.n AS double) / (SELECT sum(n) FROM w)), 2) AS specialization
FROM c JOIN w ON w.field_name = c.field_name ORDER BY specialization DESC;

-- D4: chủ đề mới nổi
SELECT topic_name, field_name, n_prev, n_recent, round(growth_ratio, 2) AS growth_ratio, round(cagr, 3) AS cagr
FROM lake.gold.topic_growth WHERE is_emerging ORDER BY growth_ratio DESC LIMIT 25;

-- D5: kết quả thí nghiệm (trung vị theo biến thể) - nguồn cho bảng trong báo cáo
SELECT exp, variant, executors, count(*) AS runs,
       round(approx_percentile(wall_s, 0.5), 1) AS median_s, round(min(wall_s), 1) AS min_s, round(max(wall_s), 1) AS max_s,
       round(avg(shuffle_read_mb)) AS shuffle_read_mb, round(avg(spill_disk_mb)) AS spill_disk_mb,
       round(avg(input_records)) AS input_records, round(avg(task_p50_s), 1) AS task_p50_s,
       round(avg(task_max_s), 1) AS task_max_s, max(join_ops) AS join_ops, max(n_exchange) AS n_exchange,
       count(DISTINCT checksum) AS distinct_checksums
FROM lake.meta.bench_results GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;
