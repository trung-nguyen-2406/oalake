"""SILVER -> GOLD: các bảng tổng hợp phục vụ dashboard (mỗi bảng = 1 phân tích bắt buộc của đề).
Mỗi bảng: lưu physical plan vào gs://BUCKET/experiments/plans/gold/<bảng>.txt (bằng chứng execution plan).

  tools/submit.sh gold build_gold.py                 # tất cả
  tools/submit.sh gold build_gold.py -- --only topic_growth,oa_by_year
"""
import argparse
import time

from common import EXP, YEAR_MAX, YEAR_MIN, explain_text, get_spark, table_stats, w1_sql, write_text

MAX_K = 100          # bỏ work có > MAX_K tổ chức khi sinh cặp hợp tác (công bố trong báo cáo)
PREV = (2017, 2020)  # giai đoạn nền
RECENT = (2021, 2024)  # giai đoạn gần
MIN_RECENT = 200     # ngưỡng số công bố tối thiểu để xét "emerging"
YR = f"BETWEEN {YEAR_MIN} AND {YEAR_MAX}"
S = "lake.silver"

GOLD = {}


def gold(name):
    def deco(fn):
        GOLD[name] = fn
        return fn
    return deco


# ---- Q1: số công bố theo năm / chủ đề (mỗi work tính 1 lần theo primary topic) ----
@gold("pubs_by_year_topic")
def _():
    return f"""
    SELECT w.publication_year AS year, t.domain_name, t.field_name, t.subfield_name,
           t.topic_id, t.display_name AS topic_name,
           count(*) AS n_works, sum(w.cited_by_count) AS n_citations,
           sum(CAST(w.is_oa AS INT)) AS n_oa
    FROM {S}.works w
    JOIN {S}.work_topics wt ON wt.work_id = w.work_id AND wt.is_primary
    JOIN {S}.topics t ON t.topic_id = wt.topic_id
    WHERE w.publication_year {YR}
    GROUP BY w.publication_year, t.domain_name, t.field_name, t.subfield_name, t.topic_id, t.display_name"""


# ---- Q2: phân bố trích dẫn (trung vị / phân vị, không chỉ trung bình) ----
@gold("citation_dist_by_year")
def _():
    return f"""
    SELECT publication_year AS year, count(*) AS n_works, avg(cited_by_count) AS mean_citations,
           percentile_approx(cited_by_count, 0.5, 10000) AS p50,
           percentile_approx(cited_by_count, 0.9, 10000) AS p90,
           percentile_approx(cited_by_count, 0.99, 10000) AS p99,
           max(cited_by_count) AS max_citations,
           avg(CASE WHEN cited_by_count = 0 THEN 1.0 ELSE 0.0 END) AS share_uncited
    FROM {S}.works
    WHERE publication_year {YR} AND cited_by_count IS NOT NULL
    GROUP BY publication_year"""


@gold("citation_dist_by_field_year")
def _():
    return f"""
    SELECT w.publication_year AS year, t.field_name, count(*) AS n_works,
           avg(w.cited_by_count) AS mean_citations,
           percentile_approx(w.cited_by_count, 0.5, 10000) AS p50,
           percentile_approx(w.cited_by_count, 0.9, 10000) AS p90,
           percentile_approx(w.cited_by_count, 0.99, 10000) AS p99
    FROM {S}.works w
    JOIN {S}.work_topics wt ON wt.work_id = w.work_id AND wt.is_primary
    JOIN {S}.topics t ON t.topic_id = wt.topic_id
    WHERE w.publication_year {YR} AND w.cited_by_count IS NOT NULL
    GROUP BY w.publication_year, t.field_name"""


@gold("citation_hist")
def _():
    return f"""
    SELECT concat(CAST(floor(publication_year / 5) * 5 AS INT), '-', CAST(floor(publication_year / 5) * 5 + 4 AS INT)) AS period,
           CASE WHEN cited_by_count = 0 THEN '0'
                WHEN cited_by_count = 1 THEN '1'
                WHEN cited_by_count < 5 THEN '2-4'
                WHEN cited_by_count < 10 THEN '5-9'
                WHEN cited_by_count < 20 THEN '10-19'
                WHEN cited_by_count < 50 THEN '20-49'
                WHEN cited_by_count < 100 THEN '50-99'
                WHEN cited_by_count < 500 THEN '100-499'
                ELSE '500+' END AS citation_bucket,
           CASE WHEN cited_by_count = 0 THEN 0 WHEN cited_by_count = 1 THEN 1 WHEN cited_by_count < 5 THEN 2
                WHEN cited_by_count < 10 THEN 3 WHEN cited_by_count < 20 THEN 4 WHEN cited_by_count < 50 THEN 5
                WHEN cited_by_count < 100 THEN 6 WHEN cited_by_count < 500 THEN 7 ELSE 8 END AS bucket_order,
           count(*) AS n_works
    FROM {S}.works
    WHERE publication_year {YR} AND cited_by_count IS NOT NULL
    GROUP BY 1, 2, 3"""


# ---- Q3: sản lượng theo tổ chức / quốc gia ----
@gold("output_by_institution_year")
def _():
    return f"""
    SELECT i.institution_id, i.display_name AS institution_name, i.country_code, i.type AS institution_type,
           w.publication_year AS year, count(*) AS n_works, sum(w.cited_by_count) AS n_citations
    FROM {S}.work_institutions wi
    JOIN {S}.works w ON w.work_id = wi.work_id
    JOIN {S}.institutions i ON i.institution_id = wi.institution_id
    WHERE w.publication_year {YR}
    GROUP BY i.institution_id, i.display_name, i.country_code, i.type, w.publication_year"""


@gold("output_by_country_year")
def _():
    return f"""
    WITH m AS (SELECT work_id, count(*) AS n_countries FROM {S}.work_countries GROUP BY work_id)
    SELECT wc.country_code, w.publication_year AS year, count(*) AS n_works,
           sum(w.cited_by_count) AS n_citations,
           sum(CASE WHEN m.n_countries >= 2 THEN 1 ELSE 0 END) AS n_intl_works
    FROM {S}.work_countries wc
    JOIN {S}.works w ON w.work_id = wc.work_id
    JOIN m ON m.work_id = wc.work_id
    WHERE w.publication_year {YR}
    GROUP BY wc.country_code, w.publication_year"""


# ---- Q4: hợp tác xuyên quốc gia ----
@gold("intl_collab_by_year")
def _():
    return f"""
    WITH m AS (SELECT work_id, count(*) AS n_countries FROM {S}.work_countries GROUP BY work_id)
    SELECT w.publication_year AS year, count(*) AS n_works_with_country,
           sum(CASE WHEN m.n_countries >= 2 THEN 1 ELSE 0 END) AS n_intl_works,
           avg(CASE WHEN m.n_countries >= 2 THEN 1.0 ELSE 0.0 END) AS share_intl
    FROM m JOIN {S}.works w ON w.work_id = m.work_id
    WHERE w.publication_year {YR}
    GROUP BY w.publication_year"""


@gold("country_collab")
def _():
    return f"""
    SELECT a.country_code AS country_a, b.country_code AS country_b, w.publication_year AS year,
           count(*) AS n_works
    FROM {S}.work_countries a
    JOIN {S}.work_countries b ON a.work_id = b.work_id AND a.country_code < b.country_code
    JOIN {S}.works w ON w.work_id = a.work_id
    WHERE w.publication_year {YR}
    GROUP BY a.country_code, b.country_code, w.publication_year"""


# ---- Q5: tăng trưởng chủ đề + chỉ báo emerging (đọc lại bảng gold Q1) ----
@gold("topic_growth")
def _():
    return f"""
    WITH base AS (SELECT topic_id, topic_name, field_name, domain_name, year, n_works
                  FROM lake.gold.pubs_by_year_topic WHERE year BETWEEN {PREV[0]} AND {RECENT[1]}),
    tot AS (SELECT year, sum(n_works) AS tot FROM base GROUP BY year),
    sh AS (SELECT b.*, b.n_works / t.tot AS share FROM base b JOIN tot t ON t.year = b.year),
    agg AS (
      SELECT topic_id, topic_name, field_name, domain_name,
             sum(CASE WHEN year BETWEEN {PREV[0]} AND {PREV[1]} THEN n_works ELSE 0 END) AS n_prev,
             sum(CASE WHEN year BETWEEN {RECENT[0]} AND {RECENT[1]} THEN n_works ELSE 0 END) AS n_recent,
             avg(CASE WHEN year BETWEEN {PREV[0]} AND {PREV[1]} THEN share END) AS share_prev,
             avg(CASE WHEN year BETWEEN {RECENT[0]} AND {RECENT[1]} THEN share END) AS share_recent,
             regr_slope(share, year) AS share_slope_per_year
      FROM sh GROUP BY topic_id, topic_name, field_name, domain_name)
    SELECT *, share_recent / share_prev AS growth_ratio,
           pow(n_recent / n_prev, 0.25) - 1 AS cagr,
           (n_recent >= {MIN_RECENT} AND share_prev > 0 AND share_recent / share_prev >= 1.5
            AND share_slope_per_year > 0) AS is_emerging
    FROM agg WHERE n_prev > 0"""


# ---- Q6: xu hướng open access và loại nguồn xuất bản ----
@gold("oa_by_year")
def _():
    return f"""
    SELECT publication_year AS year, coalesce(oa_status, 'unknown') AS oa_status,
           count(*) AS n_works, sum(CAST(coalesce(is_oa, false) AS INT)) AS n_oa
    FROM {S}.works WHERE publication_year {YR}
    GROUP BY publication_year, coalesce(oa_status, 'unknown')"""


@gold("source_type_by_year")
def _():
    return f"""
    SELECT w.publication_year AS year, coalesce(s.type, '(no source)') AS source_type,
           coalesce(s.is_in_doaj, false) AS is_in_doaj,
           count(*) AS n_works, sum(CAST(coalesce(w.is_oa, false) AS INT)) AS n_oa
    FROM {S}.works w LEFT JOIN {S}.sources s ON s.source_id = w.source_id
    WHERE w.publication_year {YR}
    GROUP BY w.publication_year, coalesce(s.type, '(no source)'), coalesce(s.is_in_doaj, false)"""


# ---- Q7 (graph-like): mạng hợp tác tổ chức = self-join work_institutions theo work_id ----
@gold("inst_collab_edges")
def _():
    return f"""
    WITH wi AS (
      SELECT wi.work_id, wi.institution_id
      FROM {S}.work_institutions wi JOIN {S}.works w ON w.work_id = wi.work_id
      WHERE w.publication_year {YR} AND w.n_institutions BETWEEN 2 AND {MAX_K})
    SELECT a.institution_id AS inst_a, b.institution_id AS inst_b, count(*) AS n_works
    FROM wi a JOIN wi b ON a.work_id = b.work_id AND a.institution_id < b.institution_id
    GROUP BY a.institution_id, b.institution_id"""


@gold("inst_collab_degree")
def _():
    return f"""
    WITH e AS (SELECT inst_a AS inst, inst_b AS partner, n_works FROM lake.gold.inst_collab_edges
               UNION ALL SELECT inst_b, inst_a, n_works FROM lake.gold.inst_collab_edges)
    SELECT i.institution_id, i.display_name AS institution_name, i.country_code, i.type AS institution_type,
           count(*) AS degree, sum(e.n_works) AS strength,
           avg(CASE WHEN p.country_code <> i.country_code THEN 1.0 ELSE 0.0 END) AS share_foreign_partners
    FROM e JOIN {S}.institutions i ON i.institution_id = e.inst
           JOIN {S}.institutions p ON p.institution_id = e.partner
    GROUP BY i.institution_id, i.display_name, i.country_code, i.type"""


@gold("inst_collab_top")
def _():
    return f"""
    SELECT e.inst_a, a.display_name AS name_a, a.country_code AS country_a,
           e.inst_b, b.display_name AS name_b, b.country_code AS country_b, e.n_works
    FROM lake.gold.inst_collab_edges e
    JOIN {S}.institutions a ON a.institution_id = e.inst_a
    JOIN {S}.institutions b ON b.institution_id = e.inst_b
    ORDER BY e.n_works DESC LIMIT 5000"""


# ---- W1: join nhiều bảng đại diện (cũng là workload benchmark) ----
@gold("field_country_year")
def _():
    return w1_sql(3)


ORDER = ["pubs_by_year_topic", "citation_dist_by_year", "citation_dist_by_field_year", "citation_hist",
         "output_by_institution_year", "output_by_country_year", "intl_collab_by_year", "country_collab",
         "topic_growth", "oa_by_year", "source_type_by_year",
         "inst_collab_edges", "inst_collab_degree", "inst_collab_top", "field_country_year"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="")
    args = ap.parse_args()
    todo = [x for x in args.only.split(",") if x] or ORDER

    spark = get_spark("build_gold")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    summary = []
    for name in todo:
        sql = GOLD[name]()
        spark.sparkContext.setJobDescription(f"gold.{name}")
        write_text(spark, f"{EXP}/plans/gold/{name}.txt", sql + "\n\n" + explain_text(spark.sql(sql)))
        t0 = time.time()
        spark.sql(f"CREATE OR REPLACE TABLE lake.gold.{name} USING iceberg AS {sql}")
        dt = time.time() - t0
        files, nbytes, rows = table_stats(spark, f"lake.gold.{name}")
        summary.append((name, rows, dt))
        print(f"GOLD {name:<30} rows={rows:>12,} time={dt:>7.1f}s size={nbytes / 1e6:.1f} MB")

    # Công bố tác động của ngưỡng MAX_K lên mạng hợp tác
    if "inst_collab_edges" in todo:
        spark.sql(f"""
          SELECT CASE WHEN n_institutions <= {MAX_K} THEN 'kept (2..{MAX_K})' ELSE 'dropped (>{MAX_K})' END AS grp,
                 count(*) AS n_works, sum(CAST(n_institutions AS BIGINT) * (n_institutions - 1) / 2) AS potential_pairs
          FROM {S}.works WHERE n_institutions >= 2 AND publication_year {YR} GROUP BY 1""").show(truncate=False)
    print("== GOLD SUMMARY ==")
    for name, rows, dt in summary:
        print(f"{name},{rows},{dt:.1f}")
    print("GOLD OK")
    spark.stop()


if __name__ == "__main__":
    main()
