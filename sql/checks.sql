-- Kiểm chứng số liệu bằng Trino (độc lập với Spark). Chạy: tools/trino.sh -f sql/checks.sql
-- Mỗi truy vấn trả về 1 dòng; cột "ok" phải là true.

-- C0: Trino thấy đủ schema
SHOW SCHEMAS FROM lake;

-- C1: Q1 khớp silver: tổng n_works năm 2020 = số work năm 2020 có primary topic nằm trong dimension
SELECT g.n AS gold_n, s.n AS silver_n, g.n = s.n AS ok
FROM (SELECT sum(n_works) AS n FROM lake.gold.pubs_by_year_topic WHERE year = 2020) g,
     (SELECT count(*) AS n FROM lake.silver.works w
      JOIN lake.silver.work_topics wt ON wt.work_id = w.work_id AND wt.is_primary
      JOIN lake.silver.topics t ON t.topic_id = wt.topic_id
      WHERE w.publication_year = 2020) s;

-- C2: Q6 khớp silver: tổng theo oa_status = số work trong khoảng năm
SELECT g.n AS gold_n, s.n AS silver_n, g.n = s.n AS ok
FROM (SELECT sum(n_works) AS n FROM lake.gold.oa_by_year) g,
     (SELECT count(*) AS n FROM lake.silver.works WHERE publication_year BETWEEN 2000 AND 2025) s;

-- C3: mạng hợp tác: tổng trọng số cạnh = tổng k(k-1)/2 của các work được giữ (bất biến chính xác)
SELECT g.n AS edge_weight, s.n AS expected_pairs, g.n = s.n AS ok
FROM (SELECT sum(n_works) AS n FROM lake.gold.inst_collab_edges) g,
     (SELECT sum(CAST(n_institutions AS bigint) * (n_institutions - 1) / 2) AS n FROM lake.silver.works
      WHERE publication_year BETWEEN 2000 AND 2025 AND n_institutions BETWEEN 2 AND 100) s;

-- C4: cạnh không trùng chiều, không self-pair
SELECT count(*) AS bad_edges, count(*) = 0 AS ok FROM lake.gold.inst_collab_edges WHERE inst_a >= inst_b;

-- C5: bảng quan hệ không trùng khoá
SELECT count(*) AS dup_pairs, count(*) = 0 AS ok FROM (
  SELECT work_id, institution_id FROM lake.silver.work_institutions GROUP BY 1, 2 HAVING count(*) > 1);

-- C6: works không trùng work_id
SELECT count(*) - count(DISTINCT work_id) AS dup_ids, count(*) = count(DISTINCT work_id) AS ok FROM lake.silver.works;

-- C7: tỷ lệ hợp tác quốc tế tính bằng join (gold) so với trường n_countries có sẵn trong record (2 nguồn độc lập;
--     lệch nhỏ là bình thường vì n_countries lấy từ authorships.countries, còn gold lấy từ institutions.country_code)
SELECT g.year, round(g.share_intl, 4) AS by_join, round(s.share, 4) AS by_record_field
FROM lake.gold.intl_collab_by_year g
JOIN (SELECT publication_year AS year, avg(CASE WHEN n_countries >= 2 THEN 1.0 ELSE 0.0 END) AS share
      FROM lake.silver.works WHERE n_countries >= 1 GROUP BY 1) s ON s.year = g.year
WHERE g.year IN (2005, 2015, 2023) ORDER BY 1;

-- C8: chất lượng dữ liệu đã ghi
SELECT table_name, "check", value, pct, note FROM lake.meta.dq_report ORDER BY table_name, "check";
