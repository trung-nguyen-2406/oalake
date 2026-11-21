"""Test logic chọn file (không cần mạng, không cần GCS).  Chạy:  python3 tests/test_selection.py"""
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark", "jobs"))
import download_openalex as d  # noqa: E402

GB = d.GB


def fake_files(n=3000, seed=1):
    rnd = random.Random(seed)
    files = []
    for i in range(n):
        day = 1 + i % 28
        size = rnd.choice([900_000, 50_000_000, 400_000_000, 520_000_000])
        files.append({"url": f"s3://openalex/data/jsonl/works/updated_date=2026-06-{day:02d}/part_{i:04d}.gz",
                      "bytes": size, "records": size // 1300})
    return files


def test_nested_and_deterministic():
    files = fake_files()
    a = d.select_works(files, [10, 20, 40])
    b = d.select_works(list(reversed(files)), [10, 20, 40])
    assert [x["url"] for x in a] == [x["url"] for x in b], "phải không phụ thuộc thứ tự manifest"
    small = d.select_works(files, [10])
    assert [x["url"] for x in small] == [x["url"] for x in a if x["tier"] == 1], "tier 1 phải là tiền tố"
    cum = 0
    for x in a:
        assert cum < [10, 20, 40][x["tier"] - 1] * GB
        cum += x["bytes"]
    assert 40 * GB <= cum < 40 * GB + 520_000_000
    t1 = sum(x["bytes"] for x in a if x["tier"] == 1)
    t12 = sum(x["bytes"] for x in a if x["tier"] <= 2)
    assert 10 * GB <= t1 < 10 * GB + 520_000_000 and 20 * GB <= t12 < 20 * GB + 520_000_000
    assert len({x["dest"] for x in a}) == len(a), "đường dẫn đích phải duy nhất"


def test_paths():
    u = "s3://openalex/data/jsonl/works/updated_date=2026-06-24/part_0007.gz"
    assert d.dest_path("works", u, 2) == "raw/openalex/works/tier=2/upd=2026-06-24/part_0007.gz"
    assert d.dest_path("topics", u.replace("works", "topics")) == "raw/openalex/topics/upd=2026-06-24/part_0007.gz"
    assert d.http_url(u) == "https://openalex.s3.amazonaws.com/data/jsonl/works/updated_date=2026-06-24/part_0007.gz"
    m = {"files": [{"url": u, "meta": {"content_length": 936733, "record_count": 499}}]}
    assert d.file_entries(m) == [{"url": u, "bytes": 936733, "records": 499}]


if __name__ == "__main__":
    test_nested_and_deterministic()
    test_paths()
    print("OK: selection tests passed")
