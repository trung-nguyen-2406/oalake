#!/usr/bin/env python3
"""Soát tên trường của file Works thật so với schema trong etl_bronze.py (chạy trong Cloud Shell, không cần cụm).

    URL=$(python3 tools/check_schema.py --pick-url)
    curl -s "$URL" | zcat | head -500 | python3 tools/check_schema.py

Mỗi dòng in ra: đường dẫn trường, % bản ghi có giá trị, ví dụ. Trường nào 0% nghĩa là tên/kiểu đã đổi
-> sửa WORK_SCHEMA và phần select tương ứng trong spark/jobs/etl_bronze.py.
"""
import json
import sys
import urllib.request

EXPECTED = [
    "id", "doi", "publication_year", "publication_date", "type", "language", "cited_by_count",
    "is_retracted", "is_paratext", "open_access.is_oa", "open_access.oa_status",
    "primary_location.source.id", "primary_topic.id",
    "topics[].id", "topics[].score",
    "authorships[].author_position", "authorships[].is_corresponding", "authorships[].author.id",
    "authorships[].institutions[].id", "authorships[].institutions[].country_code", "authorships[].countries[]",
    "referenced_works[]",
]


def walk(obj, parts):
    """Trả về danh sách giá trị tìm được theo đường dẫn (hỗ trợ '[]' cho mảng)."""
    if not parts:
        return [] if obj is None else [obj]
    p, rest = parts[0], parts[1:]
    is_arr = p.endswith("[]")
    key = p[:-2] if is_arr else p
    if not isinstance(obj, dict) or obj.get(key) is None:
        return []
    v = obj[key]
    if is_arr:
        if not isinstance(v, list):
            return []
        out = []
        for e in v:
            out.extend(walk(e, rest))
        return out
    return walk(v, rest)


def pick_url():
    m = json.loads(urllib.request.urlopen(
        "https://openalex.s3.amazonaws.com/data/jsonl/works/manifest.json", timeout=120).read())
    files = [f for f in m["files"] if 2_000_000 < int(f["meta"]["content_length"]) < 60_000_000] or m["files"]
    f = min(files, key=lambda x: int(x["meta"]["content_length"]))
    print(f["url"].replace("s3://openalex/", "https://openalex.s3.amazonaws.com/"))


def main():
    if "--pick-url" in sys.argv:
        return pick_url()
    recs = [json.loads(line) for line in sys.stdin if line.strip()]
    n = len(recs)
    print(f"{n} bản ghi; các khoá cấp 1 của bản ghi đầu: {sorted(recs[0].keys())}\n")
    bad = 0
    for path in EXPECTED:
        vals = [walk(r, path.split(".")) for r in recs]
        have = sum(1 for v in vals if v)
        ex = next((v[0] for v in vals if v), None)
        flag = "" if have else "   <-- KHÔNG THẤY"
        bad += 0 if have else 1
        print(f"{path:<46} {100.0 * have / n:6.1f}%  vd: {str(ex)[:60]}{flag}")
    print("\nKẾT LUẬN:", "schema khớp" if not bad else f"{bad} trường không thấy -> sửa etl_bronze.py")


if __name__ == "__main__":
    main()
