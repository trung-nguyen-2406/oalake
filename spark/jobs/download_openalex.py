#!/usr/bin/env python3
"""Chọn và tải subset OpenAlex (public snapshot) về GCS theo cách tái lập được.

Quy tắc chọn Works (ghi trong báo cáo, mục "subset rationale"):
  1. Đọc manifest chính thức  s3://openalex/data/jsonl/works/manifest.json  (danh sách file + kích thước).
  2. Xếp hạng mọi file theo md5(SEED + url). Thứ tự này cố định với một manifest cho trước.
  3. Lấy lần lượt theo thứ hạng cho tới khi tổng dung lượng nén chạm từng mốc tier (mặc định 10/20/40 GB).
     => tier 1 ⊂ tier 1+2 ⊂ tier 1+2+3: ba tập lồng nhau dùng cho thí nghiệm data-scale.
  4. Institutions, Topics, Sources: tải toàn bộ (dimension đầy đủ => khoá join khớp).

Chạy thử không tải gì (chạy được ngay trong Cloud Shell):
    python3 spark/jobs/download_openalex.py --dry-run
Chạy thật: dùng tools/download.sh (chạy trong cụm).
Kiểm tra lại sau khi tải:
    tools/download.sh --verify
"""
import argparse
import concurrent.futures as cf
import hashlib
import json
import re
import shutil
import sys
import threading
import time
import urllib.request

S3_BUCKET_URL = "s3://openalex/"
S3_HTTP = "https://openalex.s3.amazonaws.com/"
SEED = "oalake-2026"
DIMS = ["institutions", "topics", "sources"]
GB = 1000 ** 3
RAW_PREFIX = "raw/openalex"
UA = {"User-Agent": "oalake-student-project/1.0"}


def http_url(s3_url):
    if not s3_url.startswith(S3_BUCKET_URL):
        raise ValueError("URL lạ trong manifest: " + s3_url)
    return S3_HTTP + s3_url[len(S3_BUCKET_URL):]


def fetch_bytes(url, retries=5):
    last = None
    for i in range(retries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001 - thử lại mọi lỗi mạng
            last = e
            time.sleep(2 ** i)
    raise RuntimeError(f"không tải được {url}: {last}")


def load_manifest(entity):
    return json.loads(fetch_bytes(f"{S3_HTTP}data/jsonl/{entity}/manifest.json"))


def file_entries(manifest):
    """Chuẩn hoá danh sách file của manifest -> [{url, bytes, records}]."""
    files = manifest.get("files") or manifest.get("entries") or []
    out = []
    for f in files:
        meta = f.get("meta", {})
        out.append({
            "url": f["url"],
            "bytes": int(meta.get("content_length", 0)),
            "records": int(meta.get("record_count", 0)),
        })
    return out


def dest_path(entity, url, tier=None):
    """s3://openalex/data/jsonl/works/updated_date=2026-06-24/part_0000.gz
       -> raw/openalex/works/tier=1/upd=2026-06-24/part_0000.gz
    Dùng 'upd' (không phải 'updated_date') để Spark không nhầm với trường cùng tên trong JSON."""
    m = re.search(r"updated_date=([0-9-]+)/([^/]+)$", url)
    if not m:
        raise ValueError("không tách được updated_date từ " + url)
    upd, name = m.group(1), m.group(2)
    mid = f"tier={tier}/" if tier is not None else ""
    return f"{RAW_PREFIX}/{entity}/{mid}upd={upd}/{name}"


def select_works(files, tiers_gb, seed=SEED):
    """Trả về các file được chọn, mỗi file kèm tier (1..n) và rank."""
    ranked = sorted(files, key=lambda f: hashlib.md5((seed + f["url"]).encode()).hexdigest())
    bounds = [t * GB for t in tiers_gb]
    out, cum, ti = [], 0, 0
    for f in ranked:
        while ti < len(bounds) and cum >= bounds[ti]:
            ti += 1
        if ti >= len(bounds):
            break
        cum += f["bytes"]
        out.append({**f, "tier": ti + 1, "rank": len(out), "dest": dest_path("works", f["url"], ti + 1)})
    return out


def summarize(label, items):
    b = sum(i["bytes"] for i in items)
    r = sum(i["records"] for i in items)
    print(f"  {label:<28} files={len(items):>6}  size={b / GB:>8.2f} GB  records={r:>12,}")
    return b, r


_tls = threading.local()


def _bucket(bucket_name):
    if not hasattr(_tls, "bucket"):
        from google.cloud import storage  # import muộn để --dry-run không cần thư viện
        _tls.bucket = storage.Client().bucket(bucket_name)
    return _tls.bucket


def copy_one(bucket_name, item, retries=4):
    """Stream 1 file từ S3 (HTTPS công khai) sang GCS. Bỏ qua nếu đã có và đúng kích thước."""
    bucket = _bucket(bucket_name)
    blob = bucket.blob(item["dest"])
    last = None
    for attempt in range(retries):
        try:
            existing = bucket.get_blob(item["dest"])
            if existing is not None and existing.size == item["bytes"]:
                return {**item, "status": "skipped", "gcs_md5": existing.md5_hash, "gcs_crc32c": existing.crc32c}
            req = urllib.request.Request(http_url(item["url"]), headers=UA)
            with urllib.request.urlopen(req, timeout=300) as r:
                etag = r.headers.get("ETag", "").strip('"')
                with blob.open("wb", chunk_size=16 * 1024 * 1024) as w:
                    shutil.copyfileobj(r, w, 4 * 1024 * 1024)
            done = bucket.get_blob(item["dest"])
            if done is None or done.size != item["bytes"]:
                raise IOError(f"kích thước lệch: gcs={getattr(done, 'size', None)} manifest={item['bytes']}")
            return {**item, "status": "copied", "s3_etag": etag, "gcs_md5": done.md5_hash, "gcs_crc32c": done.crc32c}
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(5 * (attempt + 1))
    return {**item, "status": "failed", "error": str(last)}


def verify(bucket_name):
    from google.cloud import storage
    bucket = storage.Client().bucket(bucket_name)
    sel = json.loads(bucket.blob(f"{RAW_PREFIX}/_manifest/selection.json").download_as_bytes())
    want = {i["dest"]: i["bytes"] for i in sel["works"]}
    for d in sel["dims"].values():
        want.update({i["dest"]: i["bytes"] for i in d})
    have = {b.name: b.size for b in bucket.list_blobs(prefix=RAW_PREFIX + "/") if "/_manifest/" not in b.name}
    missing = sorted(set(want) - set(have))
    extra = sorted(set(have) - set(want))
    bad = sorted(k for k in want if k in have and want[k] != have[k])
    print(f"VERIFY files_expected={len(want)} present={len(have)} missing={len(missing)} "
          f"extra={len(extra)} size_mismatch={len(bad)}")
    for k in (missing + extra + bad)[:20]:
        print("   ", k)
    return not (missing or extra or bad)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", help="tên bucket GCS (không có gs://)")
    ap.add_argument("--tiers-gb", default="10,20,40", help="mốc dung lượng nén cộng dồn của từng tier, GB")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--dry-run", action="store_true", help="chỉ in danh sách chọn, không tải")
    ap.add_argument("--verify", action="store_true", help="so GCS với selection.json đã lưu")
    ap.add_argument("--skip-dims", action="store_true")
    args = ap.parse_args()

    if args.verify:
        sys.exit(0 if verify(args.bucket) else 1)

    tiers = [float(x) for x in args.tiers_gb.split(",")]
    print("== Đọc manifest OpenAlex ==")
    wm = load_manifest("works")
    wfiles = file_entries(wm)
    print(f"  release date: {wm.get('date')}  format: {wm.get('format')}")
    total_b, total_r = summarize("works (toàn bộ snapshot)", wfiles)

    selected = select_works(wfiles, tiers)
    print("== Works được chọn ==")
    for t in range(1, len(tiers) + 1):
        summarize(f"tier {t}", [s for s in selected if s["tier"] == t])
    sel_b, sel_r = summarize("tổng subset", selected)
    print(f"  tỷ lệ lấy mẫu: {sel_b / max(total_b, 1):.4%} dung lượng, {sel_r / max(total_r, 1):.4%} bản ghi")

    dims = {}
    if not args.skip_dims:
        print("== Dimension (tải toàn bộ) ==")
        for e in DIMS:
            dm = load_manifest(e)
            items = [{**f, "dest": dest_path(e, f["url"])} for f in file_entries(dm)]
            dims[e] = items
            summarize(e, items)

    if args.dry_run:
        print("DRY RUN: không tải gì.")
        return
    if not args.bucket:
        sys.exit("thiếu --bucket")

    todo = selected + [i for d in dims.values() for i in d]
    print(f"== Tải {len(todo)} file bằng {args.threads} luồng ==")
    t0 = time.time()
    results, done_bytes = [], 0
    with cf.ThreadPoolExecutor(args.threads) as ex:
        for n, res in enumerate(ex.map(lambda it: copy_one(args.bucket, it), todo), 1):
            results.append(res)
            done_bytes += res["bytes"]
            if n % 10 == 0 or n == len(todo):
                el = time.time() - t0
                print(f"  {n}/{len(todo)} file, {done_bytes / GB:.1f} GB, {el:.0f}s, "
                      f"{done_bytes / 1e6 / max(el, 1):.0f} MB/s", flush=True)
    failed = [r for r in results if r["status"] == "failed"]

    by_dest = {r["dest"]: r for r in results}
    manifest = {
        "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "seed": SEED,
        "rule": "rank works files by md5(seed+url); take in rank order until cumulative compressed bytes reach each tier bound",
        "tiers_gb": tiers,
        "source": {"bucket": "s3://openalex", "prefix": "data/jsonl", "release_date": wm.get("date"),
                   "works_total_files": len(wfiles), "works_total_bytes": total_b, "works_total_records": total_r},
        "works": [by_dest[s["dest"]] for s in selected],
        "dims": {e: [by_dest[i["dest"]] for i in items] for e, items in dims.items()},
    }
    bucket = _bucket(args.bucket)
    bucket.blob(f"{RAW_PREFIX}/_manifest/selection.json").upload_from_string(
        json.dumps(manifest, indent=1), content_type="application/json")
    bucket.blob(f"{RAW_PREFIX}/_manifest/source_works_manifest.json").upload_from_string(
        json.dumps(wm), content_type="application/json")
    print(f"== Xong: copied={sum(r['status'] == 'copied' for r in results)} "
          f"skipped={sum(r['status'] == 'skipped' for r in results)} failed={len(failed)} "
          f"trong {time.time() - t0:.0f}s ==")
    print(f"manifest: gs://{args.bucket}/{RAW_PREFIX}/_manifest/selection.json")
    for r in failed[:20]:
        print("  FAILED", r["url"], r.get("error"))
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
