import argparse
import datetime
import shutil
import subprocess
import sys

from src.certs import generate_tls_certificates
from src.config import CERTS_DIR, DATA_TSV_DIR, DOCKER_DIR, MONGO_ATLAS_DB, MONGO_DEMO_DB, MONGO_LOCAL_DB, PROJECT_ROOT
from src.dataset import RAW_DATA_DIR, prepare_dataset
from src.db import (
    bulk_upsert,
    ensure_atlas_indexes,
    ensure_local_indexes,
    get_atlas_client,
    get_atlas_db,
    get_local_client,
    get_local_db,
    is_atlas_configured,
    verify_local_security,
)
from src.docker_manager import ensure_docker_running
from src.hadoop_runner import (
    ensure_hdfs_input,
    parse_elo_diff_output,
    parse_elo_time_output,
    parse_openings_output,
    run_mapreduce_job,
)
from src.scraper import load_backup_eco_catalog, scrape_eco_encyclopedia


def cmd_setup_certs(args):
    generate_tls_certificates(force=args.force)


def cmd_prepare_data(args):
    prepare_dataset(mode=args.mode, force=args.force)


def cmd_init_hdfs(args):
    if args.mode in ("sample", "all"):
        ensure_hdfs_input("sample")
    if args.mode in ("full", "all"):
        ensure_hdfs_input("full")


def cmd_scrape(args):
    if args.from_backup:
        print("[Scraper] Wczytuje dane z lokalnej kopii zapasowej JSON...")
        docs = load_backup_eco_catalog()
    else:
        print("[Scraper] Pobieram encyklopedie kodow ECO z Wikipedii (requests + BeautifulSoup4)...")
        docs = scrape_eco_encyclopedia()
    print(f"[Scraper] Pozyskano i oczyszczono {len(docs)} rekordow ECO (A00-E99).")

    if args.target == "auto":
        if is_atlas_configured():
            targets = ["atlas", "local"]
        else:
            print("[UWAGA] MONGO_ATLAS_URI nie jest ustawiony w .env -> zapisuje tymczasowo do lokalnego MongoDB.")
            targets = ["local"]
    elif args.target == "both":
        targets = ["atlas", "local"]
    else:
        targets = [args.target]

    if "atlas" in targets:
        atlas_client = get_atlas_client()
        try:
            atlas_db = get_atlas_db(atlas_client)
            ensure_atlas_indexes(atlas_db)
            stats = bulk_upsert(atlas_db["scraped_eco_catalog"], docs)
            print(f"[MongoDB Atlas | {MONGO_ATLAS_DB}.scraped_eco_catalog] Idempotentny zapis: {stats}")
        finally:
            atlas_client.close()

    if "local" in targets:
        local_client = get_local_client()
        try:
            local_db = get_local_db(local_client, demo=False)
            local_db["scraped_eco_catalog"].create_index([("volume", 1)])
            stats = bulk_upsert(local_db["scraped_eco_catalog"], docs)
            print(f"[MongoDB Lokalna | {MONGO_LOCAL_DB}.scraped_eco_catalog] Idempotentny zapis: {stats}")
        finally:
            local_client.close()


def cmd_run_mr(args):
    mode = args.mode
    demo = mode == "sample"
    ensure_hdfs_input(mode)

    all_jobs = {
        "openings": (
            "mapper_openings.py",
            "reducer_openings.py",
            parse_openings_output,
            "mr_openings",
            {"MIN_GAMES": "10" if demo else "100"},
        ),
        "elo_time": (
            "mapper_elo_time.py",
            "reducer_elo_time.py",
            parse_elo_time_output,
            "mr_elo_time",
            None,
        ),
        "elo_diff": (
            "mapper_elo_diff.py",
            "reducer_elo_diff.py",
            parse_elo_diff_output,
            "mr_elo_diff",
            None,
        ),
    }

    selected = list(all_jobs.keys()) if args.jobs == "all" else [args.jobs]

    client = get_local_client()
    try:
        db = get_local_db(client, demo=demo)
        ensure_local_indexes(db)
        db_name = MONGO_DEMO_DB if demo else MONGO_LOCAL_DB

        for job_key in selected:
            mapper, reducer, parser_fn, col_name, env_vars = all_jobs[job_key]
            lines, metadata = run_mapreduce_job(
                job_name=job_key,
                mapper_name=mapper,
                reducer_name=reducer,
                mode=mode,
                extra_cmdenv=env_vars,
            )
            docs = parser_fn(lines)
            stats = bulk_upsert(db[col_name], docs)
            meta_stats = bulk_upsert(db["etl_metadata"], [metadata])
            print(f"[MongoDB Lokalna | {db_name}.{col_name}] Idempotentny zapis: {stats}")
            print(f"[MongoDB Lokalna | {db_name}.etl_metadata] Metadane: {meta_stats}")
    finally:
        client.close()


def cmd_sync_cloud(args):
    """Join MapReduce results from local MongoDB with scraped ECO catalog and upsert to MongoDB Atlas."""
    if not is_atlas_configured():
        print("[BLAD] Brak MONGO_ATLAS_URI w pliku .env. Najpierw uzupelnij dane chmury MongoDB Atlas.")
        sys.exit(1)

    demo = args.mode == "sample"
    local_client = get_local_client()
    atlas_client = get_atlas_client()

    try:
        local_db = get_local_db(local_client, demo=demo)
        atlas_db = get_atlas_db(atlas_client)
        ensure_atlas_indexes(atlas_db)

        eco_docs = list(atlas_db["scraped_eco_catalog"].find({}))
        if not eco_docs:
            eco_docs = list(get_local_db(local_client, demo=False)["scraped_eco_catalog"].find({}))
        eco_map = {d["eco"]: d for d in eco_docs}

        mr_openings = list(local_db["mr_openings"].find({}))
        if not mr_openings:
            print("[UWAGA] Brak dokumentow w lokalnej kolekcji mr_openings. Uruchom najpierw: python main.py run-mr")
            return

        enriched = []
        vol_acc = {}

        for doc in mr_openings:
            eco = doc["eco"]
            eco_info = eco_map.get(eco, {})
            vol = eco_info.get("volume", eco[0])
            vol_name = eco_info.get("volume_name", f"Volume {vol}")
            n = doc["total_games"]

            enriched.append({
                "_id": doc["_id"],
                "eco": eco,
                "volume": vol,
                "volume_name": vol_name,
                "opening": doc["opening"],
                "wiki_eco_name": eco_info.get("name", ""),
                "wiki_moves": eco_info.get("moves", ""),
                "wiki_url": eco_info.get("wiki_url", ""),
                "total_games": n,
                "white_win_pct": doc["white_win_pct"],
                "black_win_pct": doc["black_win_pct"],
                "draw_pct": doc["draw_pct"],
                "avg_elo": doc["avg_elo"],
                "std_elo": doc["std_elo"],
                "avg_moves": doc["avg_moves"],
                "std_moves": doc["std_moves"],
                "source_mode": args.mode,
            })

            acc = vol_acc.setdefault(vol, {
                "volume": vol,
                "volume_name": vol_name,
                "variants_count": 0,
                "total_games": 0,
                "w_weighted": 0.0,
                "b_weighted": 0.0,
                "d_weighted": 0.0,
                "elo_weighted": 0.0,
                "moves_weighted": 0.0,
            })
            acc["variants_count"] += 1
            acc["total_games"] += n
            acc["w_weighted"] += doc["white_win_pct"] * n
            acc["b_weighted"] += doc["black_win_pct"] * n
            acc["d_weighted"] += doc["draw_pct"] * n
            acc["elo_weighted"] += doc["avg_elo"] * n
            acc["moves_weighted"] += doc["avg_moves"] * n

        enriched.sort(key=lambda x: x["total_games"], reverse=True)
        top_enriched = enriched[:500]

        volume_summaries = []
        for vol, acc in sorted(vol_acc.items()):
            tg = acc["total_games"]
            volume_summaries.append({
                "_id": f"vol_{vol}_{args.mode}",
                "volume": vol,
                "volume_name": acc["volume_name"],
                "source_mode": args.mode,
                "variants_count": acc["variants_count"],
                "total_games": tg,
                "white_win_pct": round(acc["w_weighted"] / tg, 2),
                "black_win_pct": round(acc["b_weighted"] / tg, 2),
                "draw_pct": round(acc["d_weighted"] / tg, 2),
                "avg_elo": round(acc["elo_weighted"] / tg, 1),
                "avg_moves": round(acc["moves_weighted"] / tg, 2),
            })

        suffix = "_demo" if demo else ""
        s1 = bulk_upsert(atlas_db[f"enriched_openings{suffix}"], top_enriched)
        s2 = bulk_upsert(atlas_db[f"eco_volume_summary{suffix}"], volume_summaries)

        elo_time_docs = list(local_db["mr_elo_time"].find({}))
        elo_diff_docs = list(local_db["mr_elo_diff"].find({}))
        s3 = bulk_upsert(atlas_db[f"mr_elo_time_summary{suffix}"], elo_time_docs)
        s4 = bulk_upsert(atlas_db[f"mr_elo_diff_summary{suffix}"], elo_diff_docs)

        sync_meta = [{
            "_id": f"sync_{args.mode}",
            "mode": args.mode,
            "synced_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "enriched_openings_count": len(top_enriched),
            "eco_volumes_count": len(volume_summaries),
            "elo_time_count": len(elo_time_docs),
            "elo_diff_count": len(elo_diff_docs),
        }]
        bulk_upsert(atlas_db["sync_metadata"], sync_meta)

        print(f"[MongoDB Atlas] enriched_openings{suffix}:   {s1}")
        print(f"[MongoDB Atlas] eco_volume_summary{suffix}:  {s2}")
        print(f"[MongoDB Atlas] mr_elo_time_summary{suffix}: {s3}")
        print(f"[MongoDB Atlas] mr_elo_diff_summary{suffix}: {s4}")
    finally:
        local_client.close()
        atlas_client.close()


def cmd_verify_security(_args) -> bool:
    print("=== Weryfikacja zabezpieczen (TLS + Uwierzytelnianie) ===")
    local_rep = verify_local_security()
    print(f"[Lokalne MongoDB] Odrzucenie polaczenia bez TLS:   {'OK' if local_rep.get('plaintext_rejected') else 'BLAD'}")
    print(f"[Lokalne MongoDB] Odrzucenie bez uwierzytelnienia: {'OK' if local_rep.get('noauth_rejected') else 'BLAD'}")
    print(f"[Lokalne MongoDB] Polaczenie TLS + SCRAM-SHA-256:  {'OK' if local_rep.get('tls_auth_ok') else 'BLAD'}")
    if local_rep.get("error"):
        print(f"                  Szczegoly: {local_rep['error']}")

    local_ok = bool(
        local_rep.get("plaintext_rejected")
        and local_rep.get("noauth_rejected")
        and local_rep.get("tls_auth_ok")
    )

    atlas_ok = True
    if is_atlas_configured():
        try:
            atlas = get_atlas_client()
            db = get_atlas_db(atlas)
            cols = db.list_collection_names()
            atlas.close()
            print(f"[MongoDB Atlas]   Polaczenie TLS + Auth:           OK (kolekcje: {cols})")
        except Exception as exc:
            atlas_ok = False
            print(f"[MongoDB Atlas]   Polaczenie TLS + Auth:           BLAD ({exc})")
    else:
        print("[MongoDB Atlas]   NIE SKONFIGUROWANO (uzupelnij MONGO_ATLAS_URI w .env)")

    return local_ok and atlas_ok


def cmd_status(_args):
    print("=== Status baz MongoDB ===")
    try:
        lc = get_local_client()
        for label, demo in [(MONGO_LOCAL_DB, False), (MONGO_DEMO_DB, True)]:
            db = get_local_db(lc, demo=demo)
            cols = db.list_collection_names()
            counts = {c: db[c].count_documents({}) for c in sorted(cols)}
            print(f"  Lokalna [{label}]: {counts}")
        lc.close()
    except Exception as exc:
        print(f"  Lokalna: NIEDOSTEPNA ({exc})")

    if is_atlas_configured():
        try:
            ac = get_atlas_client()
            adb = get_atlas_db(ac)
            cols = adb.list_collection_names()
            counts = {c: adb[c].count_documents({}) for c in sorted(cols)}
            print(f"  Atlas   [{MONGO_ATLAS_DB}]: {counts}")
            ac.close()
        except Exception as exc:
            print(f"  Atlas:   BLAD ({exc})")
    else:
        print("  Atlas:   NIE SKONFIGUROWANO (brak MONGO_ATLAS_URI w .env)")


def cmd_run_all(args):
    """Run the entire end-to-end Big Data pipeline idempotently."""
    print("============================================================")
    print(f"  START PELNEGO PIPELINE'U (tryb: {args.mode})")
    print("============================================================")

    print("\n[1/8] Certyfikaty TLS dla lokalnego MongoDB...")
    generate_tls_certificates(force=False)

    print("\n[2/8] Klaster Docker (Hadoop + lokalne MongoDB z TLS)...")
    ensure_docker_running(build=False)

    print("\n[3/8] Weryfikacja szyfrowania TLS i uwierzytelniania...")
    if not cmd_verify_security(args):
        print("[BLAD] Weryfikacja zabezpieczen TLS/Auth nie powiodla sie. Przerywam pipeline.")
        sys.exit(1)

    print("\n[4/8] Przygotowanie zbioru danych (Hugging Face -> TSV)...")
    prepare_dataset(mode=args.mode, force=False)

    print("\n[5/8] Weryfikacja i import danych do HDFS...")
    ensure_hdfs_input(args.mode)

    print("\n[6/8] Web Scraping encyklopedii ECO (Wikipedia -> MongoDB)...")
    scrape_ns = argparse.Namespace(target="auto", from_backup=args.from_backup)
    cmd_scrape(scrape_ns)

    if args.skip_mr:
        print("\n[7/8] Pominieto Hadoop MapReduce (--skip-mr).")
    else:
        print("\n[7/8] Przetwarzanie rozproszone Hadoop MapReduce (3 analizy)...")
        mr_ns = argparse.Namespace(mode=args.mode, jobs="all")
        cmd_run_mr(mr_ns)

    print("\n[8/8] Synchronizacja wzbogaconych wynikow do MongoDB Atlas...")
    if is_atlas_configured():
        sync_ns = argparse.Namespace(mode=args.mode)
        cmd_sync_cloud(sync_ns)
    else:
        print("[UWAGA] Pominieto sync-cloud (brak MONGO_ATLAS_URI w .env).")

    print("\n============================================================")
    cmd_status(args)
    print("============================================================")

    if args.dashboard:
        print("\nUruchamiam dashboard Streamlit...")
        subprocess.run(
            [sys.executable, "-m", "streamlit", "run", str(PROJECT_ROOT / "dashboard.py")],
            check=False,
        )


def cmd_reset(args):
    """Reset databases, HDFS volumes, and optionally certificates and local datasets."""
    wipe_certs = args.with_certs or args.all
    wipe_tsv = args.with_tsv or args.all
    wipe_raw = args.with_raw_data or args.all

    plan = [
        "Wyczyscic wszystkie kolekcje w chmurze MongoDB Atlas (chess_cloud)",
        "Zatrzymac i usunac kontenery oraz wolumeny Dockera (HDFS + lokalne MongoDB)",
        "Usunac katalog output/ (kopia zapasowa scrapera)",
    ]
    if wipe_certs:
        plan.append("Usunac katalog certs/ (lokalne certyfikaty TLS)")
    if wipe_tsv:
        plan.append("Usunac katalog lichess_tsv/ (przekonwertowane pliki TSV i probka)")
    if wipe_raw:
        plan.append("Usunac katalog lichess_data/ (surowe pliki Parquet z Hugging Face)")

    print("=== PLAN RESETU SRODOWISKA ===")
    for item in plan:
        print(f"  - {item}")

    if not args.yes:
        ans = input("\nCzy na pewno chcesz kontynuowac? Wpisz 'TAK', aby potwierdzic: ").strip()
        if ans.upper() != "TAK":
            print("[Reset] Anulowano.")
            return

    # 1. Clear MongoDB Atlas collections
    if is_atlas_configured():
        try:
            ac = get_atlas_client()
            adb = get_atlas_db(ac)
            cols = adb.list_collection_names()
            for col in cols:
                adb.drop_collection(col)
            ac.close()
            print(f"[Reset] Wyczyszczono MongoDB Atlas ({MONGO_ATLAS_DB}): usunieto {len(cols)} kolekcji.")
        except Exception as exc:
            print(f"[Reset] Ostrzezenie - nie udalo sie wyczyscic MongoDB Atlas: {exc}")
    else:
        print("[Reset] Pominieto MongoDB Atlas (brak MONGO_ATLAS_URI w .env).")

    # 2. Remove Docker containers & volumes (resets HDFS + local MongoDB completely)
    compose_file = DOCKER_DIR / "docker-compose.yml"
    print("[Reset] Usuwam kontenery i wolumeny Dockera (HDFS + lokalne MongoDB)...")
    subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "down", "-v", "--remove-orphans"],
        check=False,
    )

    # 3. Remove output/ and optional local directories
    dirs_to_remove = [PROJECT_ROOT / "output"]
    if wipe_certs:
        dirs_to_remove.append(CERTS_DIR)
    if wipe_tsv:
        dirs_to_remove.append(DATA_TSV_DIR)
    if wipe_raw:
        dirs_to_remove.append(RAW_DATA_DIR)

    for d in dirs_to_remove:
        if d.exists():
            for child in d.iterdir():
                if child.name == ".gitkeep":
                    continue
                if child.is_dir():
                    shutil.rmtree(child, ignore_errors=True)
                else:
                    try:
                        child.unlink()
                    except OSError:
                        pass
            print(f"[Reset] Wyczyszczono katalog: {d}")

    print("\n[Reset] Zakonczono! Aby uruchomic projekt od zera, wpisz:")
    print("        python main.py run-all --mode full")


def main():
    parser = argparse.ArgumentParser(
        description="Big Data Chess Analytics — HDFS + Hadoop MapReduce + Web Scraping + MongoDB (Lokalna + Atlas TLS)"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_all = sub.add_parser("run-all", help="Uruchom caly pipeline od A do Z (idempotentnie)")
    p_all.add_argument("--mode", choices=["sample", "full"], default="full")
    p_all.add_argument("--skip-mr", action="store_true", help="Pomin uruchamianie MapReduce")
    p_all.add_argument("--from-backup", action="store_true", help="Uzyj lokalnego backupu JSON zamiast scrapingu online")
    p_all.add_argument("--dashboard", action="store_true", help="Uruchom dashboard Streamlit po zakonczeniu")
    p_all.set_defaults(func=cmd_run_all)

    p_reset = sub.add_parser("reset", help="Wyczysc bazy MongoDB, HDFS (wolumeny Dockera) i opcjonalnie dane lokalne")
    p_reset.add_argument("--with-certs", action="store_true", help="Usun rowniez lokalne certyfikaty TLS (certs/)")
    p_reset.add_argument("--with-tsv", action="store_true", help="Usun rowniez przekonwertowane pliki TSV (lichess_tsv/)")
    p_reset.add_argument("--with-raw-data", action="store_true", help="Usun rowniez surowe pliki Parquet (lichess_data/)")
    p_reset.add_argument("--all", action="store_true", help="Pelny reset od totalnego zera (usuwa wszystko: bazy, HDFS, certs, TSV i Parquet)")
    p_reset.add_argument("--yes", action="store_true", help="Pomin pytanie o potwierdzenie")
    p_reset.set_defaults(func=cmd_reset)

    p_certs = sub.add_parser("setup-certs", help="Wygeneruj lokalne certyfikaty TLS dla MongoDB")
    p_certs.add_argument("--force", action="store_true", help="Nadpisz istniejace certyfikaty")
    p_certs.set_defaults(func=cmd_setup_certs)

    p_data = sub.add_parser("prepare-data", help="Pobierz dane z Hugging Face i przekonwertuj do TSV (idempotentnie)")
    p_data.add_argument("--mode", choices=["sample", "full"], default="full")
    p_data.add_argument("--force", action="store_true", help="Wymus ponowne pobranie i konwersje")
    p_data.set_defaults(func=cmd_prepare_data)

    p_hdfs = sub.add_parser("init-hdfs", help="Wgraj dane TSV do HDFS (idempotentnie)")
    p_hdfs.add_argument("--mode", choices=["sample", "full", "all"], default="all")
    p_hdfs.set_defaults(func=cmd_init_hdfs)

    p_scrape = sub.add_parser("scrape", help="Zeskrapuj encyklopedie ECO z Wikipedii i zapisz do MongoDB")
    p_scrape.add_argument("--target", choices=["auto", "atlas", "local", "both"], default="auto")
    p_scrape.add_argument("--from-backup", action="store_true", help="Uzyj lokalnego backupu JSON (tryb offline)")
    p_scrape.set_defaults(func=cmd_scrape)

    p_mr = sub.add_parser("run-mr", help="Uruchom zadania Hadoop MapReduce i zapisz agregaty do lokalnego MongoDB")
    p_mr.add_argument("--mode", choices=["sample", "full"], default="sample")
    p_mr.add_argument("--jobs", choices=["all", "openings", "elo_time", "elo_diff"], default="all")
    p_mr.set_defaults(func=cmd_run_mr)

    p_sync = sub.add_parser("sync-cloud", help="Polacz dane z MapReduce i scrapingu oraz wyslij do MongoDB Atlas")
    p_sync.add_argument("--mode", choices=["sample", "full"], default="full")
    p_sync.set_defaults(func=cmd_sync_cloud)

    p_sec = sub.add_parser("verify-security", help="Zweryfikuj szyfrowanie TLS i uwierzytelnianie w obu bazach MongoDB")
    p_sec.set_defaults(func=cmd_verify_security)

    p_stat = sub.add_parser("status", help="Pokaz stan kolekcji i liczbe dokumentow w obu bazach")
    p_stat.set_defaults(func=cmd_status)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
