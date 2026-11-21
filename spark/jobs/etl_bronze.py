"""RAW (JSONL.gz trên GCS) -> lake.bronze.works (Iceberg).

Bronze = bản ghi Works đã ép kiểu, chỉ giữ trường cần dùng, vẫn còn lồng (mảng authorships/topics/references).
Làm 1 lần vì parse JSON là bước đắt nhất; silver đọc lại bronze (Parquet) nên chạy nhanh.

  tools/submit.sh bronze etl_bronze.py -- --limit-files 2      # pilot
  tools/submit.sh bronze etl_bronze.py                         # đầy đủ
"""
import argparse

from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import RAW, get_spark, list_files, oid, table_stats, write_fact

S, A = T.StructType, T.ArrayType
f = T.StructField
STR, LNG, DBL, BOOL = T.StringType(), T.LongType(), T.DoubleType(), T.BooleanType()

# Chỉ khai báo trường cần dùng. Trường khác trong JSON (abstract, locations, ...) bị bỏ qua khi parse.
WORK_SCHEMA = S([
    f("id", STR), f("doi", STR),
    f("publication_year", LNG), f("publication_date", STR),
    f("type", STR), f("language", STR),
    f("cited_by_count", LNG), f("is_retracted", BOOL), f("is_paratext", BOOL),
    f("open_access", S([f("is_oa", BOOL), f("oa_status", STR)])),
    f("primary_location", S([f("source", S([f("id", STR)]))])),
    f("primary_topic", S([f("id", STR)])),
    f("topics", A(S([f("id", STR), f("score", DBL)]))),
    f("authorships", A(S([
        f("author_position", STR), f("is_corresponding", BOOL),
        f("author", S([f("id", STR)])),
        f("institutions", A(S([f("id", STR), f("country_code", STR)]))),
        f("countries", A(STR)),
    ]))),
    f("referenced_works", A(STR)),
    f("_corrupt", STR),
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit-files", type=int, default=0, help="pilot: chỉ đọc N file đầu")
    args = ap.parse_args()

    spark = get_spark("etl_bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")

    base = f"{RAW}/works/"
    paths = list_files(spark, f"{RAW}/works/tier=*/upd=*/*.gz")
    if not paths:
        raise SystemExit(f"Không thấy file nào dưới {base}. Đã chạy tools/download.sh chưa?")
    if args.limit_files:
        paths = paths[: args.limit_files]
    print(f"đọc {len(paths)} file raw")

    raw = (spark.read.schema(WORK_SCHEMA)
           .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt")
           .json(paths))
    # tier và updated_date lấy từ đường dẫn file (…/tier=2/upd=2026-06-24/part_0001.gz), không phụ thuộc partition discovery
    src = F.input_file_name()

    empty_l = F.array().cast("array<bigint>")
    empty_s = F.array().cast("array<string>")
    bronze = raw.select(
        oid("id").alias("work_id"),
        F.col("doi"),
        F.col("publication_year").cast("int").alias("publication_year"),
        F.col("publication_date"),
        F.col("type"), F.col("language"),
        F.col("cited_by_count"),
        F.col("is_retracted"), F.col("is_paratext"),
        F.col("open_access.is_oa").alias("is_oa"),
        F.col("open_access.oa_status").alias("oa_status"),
        oid("primary_location.source.id").alias("source_id"),
        oid("primary_topic.id").alias("primary_topic_id"),
        F.transform("topics", lambda t: F.struct(
            oid(t["id"]).alias("topic_id"), t["score"].alias("score"))).alias("topics"),
        F.transform("authorships", lambda a: F.struct(
            oid(a["author"]["id"]).alias("author_id"),
            a["author_position"].alias("position"),
            a["is_corresponding"].alias("is_corresponding"),
            F.coalesce(F.transform(a["institutions"], lambda i: oid(i["id"])), empty_l).alias("institution_ids"),
            F.coalesce(a["countries"], empty_s).alias("countries"),
        )).alias("authorships"),
        F.transform("referenced_works", lambda r: oid(r)).alias("referenced_work_ids"),
        F.col("_corrupt").isNotNull().alias("is_corrupt"),
        F.substring("_corrupt", 1, 500).alias("corrupt_head"),
        F.regexp_extract(src, r"/tier=(\d+)/", 1).cast("int").alias("tier"),
        F.regexp_extract(src, r"/upd=([0-9-]+)/", 1).alias("src_updated_date"),
        src.alias("src_file"),
    )
    write_fact(bronze, "lake.bronze.works")

    files, nbytes, rows = table_stats(spark, "lake.bronze.works")
    print(f"BRONZE lake.bronze.works rows={rows:,} files={files} size={nbytes / 1e9:.2f} GB")
    spark.table("lake.bronze.works").groupBy("tier").agg(
        F.count("*").alias("rows"),
        F.sum(F.col("is_corrupt").cast("int")).alias("corrupt"),
        F.sum(F.col("work_id").isNull().cast("int")).alias("null_id"),
        F.countDistinct("src_file").alias("files"),
    ).orderBy("tier").show()
    print("Mẫu 3 dòng để soát tên trường (cột nào toàn NULL nghĩa là schema lệch với JSON):")
    spark.table("lake.bronze.works").filter("NOT is_corrupt").limit(3).show(truncate=80, vertical=True)
    nulls = spark.table("lake.bronze.works").filter("NOT is_corrupt").agg(*[
        F.avg(F.col(c).isNull().cast("double")).alias(c)
        for c in ["work_id", "publication_year", "type", "cited_by_count", "is_oa", "source_id",
                  "primary_topic_id", "topics", "authorships", "referenced_work_ids"]
    ])
    print("Tỷ lệ NULL theo cột (bronze):")
    nulls.show(vertical=True)
    print("BRONZE OK")
    spark.stop()


if __name__ == "__main__":
    main()
