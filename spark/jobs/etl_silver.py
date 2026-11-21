"""BRONZE -> SILVER: bảng thực thể + bảng quan hệ đã chuẩn hoá, kèm báo cáo chất lượng dữ liệu.

Bảng tạo ra (namespace lake.silver):
  works, work_topics, work_authorships, authorship_institutions, work_institutions,
  work_countries, work_references            (fact, partition theo tier)
  institutions, topics, sources              (dimension, tải toàn bộ)
Báo cáo: lake.meta.dq_report + gs://BUCKET/experiments/dq/dq_report.json

  tools/submit.sh silver etl_silver.py
"""
import json

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import EXP, RAW, asize, get_spark, oid, table_stats, write_dim, write_fact, write_text

S, f = T.StructType, T.StructField
STR, LNG, BOOL = T.StringType(), T.LongType(), T.BooleanType()
NAMED = S([f("id", STR), f("display_name", STR)])

INST_SCHEMA = S([f("id", STR), f("ror", STR), f("display_name", STR), f("country_code", STR),
                 f("type", STR), f("works_count", LNG), f("cited_by_count", LNG)])
TOPIC_SCHEMA = S([f("id", STR), f("display_name", STR), f("subfield", NAMED), f("field", NAMED),
                  f("domain", NAMED), f("works_count", LNG)])
SOURCE_SCHEMA = S([f("id", STR), f("display_name", STR), f("type", STR), f("is_oa", BOOL),
                   f("is_in_doaj", BOOL), f("host_organization_name", STR), f("country_code", STR),
                   f("works_count", LNG)])

DQ = []  # (check, table, value, denominator, note)


def dq(check, table, value, denom=None, note=""):
    DQ.append((check, table, int(value), None if denom is None else int(denom), note))
    pct = "" if not denom else f" ({100.0 * value / denom:.3f}%)"
    print(f"DQ {table:<28} {check:<34} {int(value):>14,}{pct} {note}")


def build_dims(spark):
    inst = (spark.read.schema(INST_SCHEMA).json(f"{RAW}/institutions/")
            .select(oid("id").alias("institution_id"), "display_name", "ror", "country_code", "type",
                    "works_count", "cited_by_count")
            .filter("institution_id IS NOT NULL").dropDuplicates(["institution_id"]))
    write_dim(inst, "lake.silver.institutions")

    topics = (spark.read.schema(TOPIC_SCHEMA).json(f"{RAW}/topics/")
              .select(oid("id").alias("topic_id"), "display_name",
                      oid("subfield.id").alias("subfield_id"), F.col("subfield.display_name").alias("subfield_name"),
                      oid("field.id").alias("field_id"), F.col("field.display_name").alias("field_name"),
                      oid("domain.id").alias("domain_id"), F.col("domain.display_name").alias("domain_name"),
                      "works_count")
              .filter("topic_id IS NOT NULL").dropDuplicates(["topic_id"]))
    write_dim(topics, "lake.silver.topics")

    sources = (spark.read.schema(SOURCE_SCHEMA).json(f"{RAW}/sources/")
               .select(oid("id").alias("source_id"), "display_name", "type", "is_oa", "is_in_doaj",
                       "host_organization_name", "country_code", "works_count")
               .filter("source_id IS NOT NULL").dropDuplicates(["source_id"]))
    write_dim(sources, "lake.silver.sources")

    for t in ["institutions", "topics", "sources"]:
        dq("rows", f"silver.{t}", spark.table(f"lake.silver.{t}").count())
    i = spark.table("lake.silver.institutions")
    dq("null_country_code", "silver.institutions", i.filter("country_code IS NULL").count(), i.count())


def clean_works(spark):
    """Áp quy tắc loại bản ghi và khử trùng work_id. Trả về DataFrame bronze đã sạch."""
    b = spark.table("lake.bronze.works")
    a = b.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("is_corrupt").cast("int")).alias("corrupt"),
        F.sum((~F.col("is_corrupt") & F.col("work_id").isNull()).cast("int")).alias("null_id"),
        F.sum((F.col("work_id").isNotNull() & F.coalesce("is_paratext", F.lit(False))).cast("int")).alias("paratext"),
    ).collect()[0]
    dq("rows", "bronze.works", a["rows"])
    dq("rejected_malformed_json", "bronze.works", a["corrupt"] or 0, a["rows"], "loại")
    dq("rejected_null_id", "bronze.works", a["null_id"] or 0, a["rows"], "loại")
    dq("rejected_paratext", "bronze.works", a["paratext"] or 0, a["rows"], "loại: bìa, mục lục...")

    valid = b.filter("NOT is_corrupt AND work_id IS NOT NULL AND NOT coalesce(is_paratext, false)")
    dup_ids = valid.groupBy("work_id").count().filter("count > 1").select("work_id").cache()
    n_dup_ids = dup_ids.count()
    if n_dup_ids == 0:
        dq("duplicate_work_ids", "bronze.works", 0, a["rows"], "không có trùng")
        return valid
    # Có trùng: giữ bản có updated_date mới nhất cho mỗi work_id.
    w = Window.partitionBy("work_id").orderBy(F.col("src_updated_date").desc(), F.col("src_file").desc())
    keep = (valid.join(dup_ids, "work_id", "left_semi")
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn"))
    rest = valid.join(dup_ids, "work_id", "left_anti")
    dq("duplicate_work_ids", "bronze.works", n_dup_ids, a["rows"], "giữ bản updated_date mới nhất")
    return rest.unionByName(keep)


def build_facts(spark, clean):
    # array_compact bỏ phần tử NULL để n_institutions khớp đúng với số dòng của work_institutions
    flat_inst = F.array_distinct(F.array_compact(F.flatten(F.transform("authorships", lambda x: x["institution_ids"]))))
    flat_ctry = F.array_distinct(F.array_compact(F.flatten(F.transform("authorships", lambda x: x["countries"]))))
    works = clean.select(
        "work_id", "doi",
        F.when(F.col("publication_year").between(1800, 2026), F.col("publication_year")).alias("publication_year"),
        F.to_date("publication_date").alias("publication_date"),
        "type", "language",
        F.when(F.col("cited_by_count") >= 0, F.col("cited_by_count")).alias("cited_by_count"),
        "is_oa", "oa_status", "source_id", "primary_topic_id",
        F.coalesce("is_retracted", F.lit(False)).alias("is_retracted"),
        asize("authorships").alias("n_authors"),
        asize(flat_inst).alias("n_institutions"),
        asize(flat_ctry).alias("n_countries"),
        asize("topics").alias("n_topics"),
        asize(F.array_compact("referenced_work_ids")).alias("n_refs"),
        "tier",
    )
    write_fact(works, "lake.silver.works")

    wt = (clean.select("work_id", "tier", "primary_topic_id", F.posexplode("topics").alias("pos", "t"))
          .select("work_id", F.col("t.topic_id").alias("topic_id"), F.col("t.score").alias("score"),
                  (F.col("pos") + 1).alias("rank"),
                  F.coalesce(F.col("t.topic_id") == F.col("primary_topic_id"), F.col("pos") == 0).alias("is_primary"),
                  "tier")
          .filter("topic_id IS NOT NULL"))
    write_fact(wt, "lake.silver.work_topics")

    wa = (clean.select("work_id", "tier", F.posexplode("authorships").alias("pos", "a"))
          .select("work_id", (F.col("pos") + 1).alias("author_seq"),
                  F.col("a.author_id").alias("author_id"), F.col("a.position").alias("author_position"),
                  F.coalesce(F.col("a.is_corresponding"), F.lit(False)).alias("is_corresponding"),
                  F.size("a.institution_ids").alias("n_institutions"),
                  F.col("a.institution_ids").getItem(0).alias("first_institution_id"),
                  F.col("a.institution_ids").alias("_inst"), "tier"))
    write_fact(wa.drop("_inst"), "lake.silver.work_authorships")

    ai = (wa.select("work_id", "author_seq", "author_id", F.explode("_inst").alias("institution_id"), "tier")
          .filter("institution_id IS NOT NULL"))
    write_fact(ai, "lake.silver.authorship_institutions")

    # Bảng dẫn xuất: mỗi cặp (work, institution) đúng 1 dòng -> dùng để đếm sản lượng và sinh cặp hợp tác.
    wi = spark.table("lake.silver.authorship_institutions").select("work_id", "institution_id", "tier").distinct()
    write_fact(wi, "lake.silver.work_institutions")

    # Mỗi cặp (work, country) đúng 1 dòng; country lấy từ dimension institutions (không tự suy diễn).
    wc = (spark.table("lake.silver.work_institutions").alias("wi")
          .join(spark.table("lake.silver.institutions").alias("i"), "institution_id")
          .filter("i.country_code IS NOT NULL")
          .select("wi.work_id", "i.country_code", "wi.tier").distinct())
    write_fact(wc, "lake.silver.work_countries")

    refs = (clean.select(F.col("work_id").alias("citing_work_id"), "tier",
                         F.explode("referenced_work_ids").alias("cited_work_id"))
            .filter("cited_work_id IS NOT NULL")
            .select("citing_work_id", "cited_work_id", "tier"))
    write_fact(refs, "lake.silver.work_references")


def quality_report(spark):
    w = spark.table("lake.silver.works")
    n = w.count()
    dq("rows", "silver.works", n)
    c = w.agg(*[F.sum(F.expr(e).cast("int")).alias(k) for k, e in {
        "null_publication_year": "publication_year IS NULL",
        "year_outside_2000_2025": "publication_year < 2000 OR publication_year > 2025",
        "null_cited_by_count": "cited_by_count IS NULL",
        "null_type": "type IS NULL",
        "null_is_oa": "is_oa IS NULL",
        "null_primary_topic": "primary_topic_id IS NULL",
        "null_source_id": "source_id IS NULL",
        "no_authorship": "n_authors = 0",
        "no_institution": "n_institutions = 0",
        "no_country": "n_countries = 0",
        "no_reference": "n_refs = 0",
        "institutions_gt_100": "n_institutions > 100",
    }.items()]).collect()[0].asDict()
    for k, v in c.items():
        dq(k, "silver.works", v or 0, n)

    for t in ["work_topics", "work_authorships", "authorship_institutions", "work_institutions",
              "work_countries", "work_references"]:
        files, nbytes, rows = table_stats(spark, f"lake.silver.{t}")
        dq("rows", f"silver.{t}", rows, None, f"files={files} size_mb={nbytes / 1e6:.0f}")
    files, nbytes, rows = table_stats(spark, "lake.silver.works")
    dq("size_mb", "silver.works", nbytes / 1e6, None, f"files={files}")

    wa = spark.table("lake.silver.work_authorships")
    dq("authorship_without_institution", "silver.work_authorships",
       wa.filter("first_institution_id IS NULL").count(), wa.count(), "khoá NULL -> nguồn skew ở E4")

    # Độ phủ khoá ngoại (join key coverage)
    def orphans(fact, key, dim, dim_key):
        ft = spark.table(f"lake.silver.{fact}").filter(f"{key} IS NOT NULL")
        d = spark.table(f"lake.silver.{dim}").select(F.col(dim_key).alias(key))
        dq(f"fk_{key}_not_in_{dim}", f"silver.{fact}", ft.join(d, key, "left_anti").count(), ft.count())

    orphans("work_topics", "topic_id", "topics", "topic_id")
    orphans("work_institutions", "institution_id", "institutions", "institution_id")
    orphans("works", "source_id", "sources", "source_id")

    refs = spark.table("lake.silver.work_references")
    in_subset = refs.join(w.select(F.col("work_id").alias("cited_work_id")), "cited_work_id", "left_semi").count()
    dq("citation_target_in_subset", "silver.work_references", in_subset, refs.count(),
       "phần còn lại là dangling (đích ngoài subset)")

    print("Số dòng theo tier:")
    w.groupBy("tier").count().orderBy("tier").show()

    schema = "check STRING, table_name STRING, value BIGINT, denominator BIGINT, note STRING"
    df = spark.createDataFrame(DQ, schema).withColumn(
        "pct", F.when(F.col("denominator") > 0, F.round(100.0 * F.col("value") / F.col("denominator"), 4)))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
    write_dim(df, "lake.meta.dq_report")
    write_text(spark, f"{EXP}/dq/dq_report.json", json.dumps(
        [dict(zip(["check", "table", "value", "denominator", "note"], r)) for r in DQ], indent=1, ensure_ascii=False))


def main():
    spark = get_spark("etl_silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
    build_dims(spark)
    clean = clean_works(spark)
    build_facts(spark, clean)
    quality_report(spark)
    print("SILVER OK")
    spark.stop()


if __name__ == "__main__":
    main()
