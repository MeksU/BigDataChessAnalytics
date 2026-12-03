import os
import re
from pathlib import Path

import pyarrow.parquet as pq
from huggingface_hub import snapshot_download

from src.config import DATA_TSV_DIR, HDFS_FULL_FILE, HDFS_SAMPLE_FILE, PROJECT_ROOT

RAW_DATA_DIR = PROJECT_ROOT / "lichess_data"
SHARD_TOTAL_RE = re.compile(r"-of-(\d+)\.parquet$")
SELECTED_MONTHS = ["month=01", "month=02", "month=03", "month=04", "month=05", "month=06"]
COLUMNS = [
    "Event",
    "WhiteElo",
    "BlackElo",
    "Result",
    "ECO",
    "Opening",
    "TimeControl",
    "Termination",
    "movetext",
]
TEXT_CLEAN_COLS = ["Event", "Opening", "movetext"]


def _find_parquet_files_for_month(month: str) -> list[Path]:
    found: list[Path] = []
    if not RAW_DATA_DIR.exists():
        return found
    for root, _, files in os.walk(RAW_DATA_DIR):
        if month in root:
            for fname in sorted(files):
                if fname.endswith(".parquet"):
                    found.append(Path(root) / fname)
    found.sort()
    return found


def _clean_df_text(df):
    for col in ("WhiteElo", "BlackElo"):
        if col in df.columns:
            df[col] = df[col].astype("Int64")
    for col in TEXT_CLEAN_COLS:
        df[col] = (
            df[col]
            .astype(str)
            .str.replace("\t", " ", regex=False)
            .str.replace("\n", " ", regex=False)
            .str.replace("\r", " ", regex=False)
        )
    return df


def _create_sample_from_full(full_tsv: Path, sample_tsv: Path) -> None:
    with open(full_tsv, "r", encoding="utf-8") as f_in, open(
        sample_tsv, "w", encoding="utf-8", newline="\n"
    ) as f_s:
        for i, line in enumerate(f_in):
            if i >= 10_000:
                break
            f_s.write(line)
    print(f"[Dataset] Wycieto probke {sample_tsv.name} (10 000 wierszy) z gotowego pliku {full_tsv.name}.")


def _prepare_sample_fast(sample_tsv: Path, full_tsv: Path) -> None:
    """Fast path for --mode sample: avoid downloading/converting all 7.73 GB."""
    if full_tsv.exists() and full_tsv.stat().st_size > 1024 ** 3:
        _create_sample_from_full(full_tsv, sample_tsv)
        return

    parquets = _find_parquet_files_for_month("month=01")
    if not parquets:
        print("[Dataset] Tryb sample: pobieram 1 plik Parquet (month=01) z Hugging Face...")
        snapshot_download(
            repo_id="Lichess/standard-chess-games",
            repo_type="dataset",
            local_dir=str(RAW_DATA_DIR),
            allow_patterns=["data/year=2015/month=01/train-00000-of-*.parquet"],
        )
        parquets = _find_parquet_files_for_month("month=01")

    if not parquets:
        raise FileNotFoundError("Nie udalo sie pobrac pojedynczego pliku Parquet dla probki.")

    pf = pq.ParquetFile(str(parquets[0]))
    for batch in pf.iter_batches(batch_size=10_000, columns=COLUMNS):
        df = _clean_df_text(batch.to_pandas())
        df.head(10_000).to_csv(sample_tsv, sep="\t", index=False, header=False, lineterminator="\n")
        print(f"[Dataset] Utworzono probke: {sample_tsv} (10 000 wierszy z {parquets[0].name}).")
        return


def _is_month_complete(month: str) -> bool:
    """Check if all parquet shards (e.g. 3/3 from '-of-00003.parquet') exist for a month."""
    files = _find_parquet_files_for_month(month)
    if not files:
        return False
    match = SHARD_TOTAL_RE.search(files[0].name)
    if match:
        expected_total = int(match.group(1))
        return len(files) >= expected_total
    return True


def ensure_raw_parquet_downloaded(force: bool = False) -> None:
    """Download Lichess 2015 Jan-Jun parquet shards from Hugging Face if missing or incomplete."""
    missing_months = [m for m in SELECTED_MONTHS if force or not _is_month_complete(m)]
    if not missing_months:
        print(f"[Dataset] Pliki Parquet ({len(SELECTED_MONTHS)} miesiecy) juz istnieja w {RAW_DATA_DIR}.")
        return

    patterns = [f"data/year=2015/{m}/*" for m in missing_months]
    print(f"[Dataset] Pobieram brakujace miesiace z Hugging Face: {missing_months}...")
    snapshot_download(
        repo_id="Lichess/standard-chess-games",
        repo_type="dataset",
        local_dir=str(RAW_DATA_DIR),
        allow_patterns=patterns,
    )
    print("[Dataset] Pobieranie surowych plikow Parquet zakonczone.")


def prepare_dataset(mode: str = "full", force: bool = False) -> dict[str, Path]:
    """Idempotently prepare lichess_2015_6_months.tsv and probka.tsv from Hugging Face Parquet."""
    DATA_TSV_DIR.mkdir(parents=True, exist_ok=True)
    full_tsv = DATA_TSV_DIR / HDFS_FULL_FILE
    sample_tsv = DATA_TSV_DIR / HDFS_SAMPLE_FILE

    full_ready = full_tsv.exists() and full_tsv.stat().st_size > 1024 ** 3
    sample_ready = sample_tsv.exists() and sample_tsv.stat().st_size > 0

    if mode == "sample":
        if sample_ready and not force:
            print(f"[Dataset] Probka juz istnieje: {sample_tsv} ({sample_tsv.stat().st_size / (1024**2):.2f} MB) - pomijam.")
            return {"sample_tsv": sample_tsv, "full_tsv": full_tsv}
        _prepare_sample_fast(sample_tsv, full_tsv)
        return {"sample_tsv": sample_tsv, "full_tsv": full_tsv}

    # mode == "full"
    if not force and full_ready:
        if not sample_ready:
            _create_sample_from_full(full_tsv, sample_tsv)
        print(
            f"[Dataset] Pliki TSV juz istnieja: {full_tsv.name} ({full_tsv.stat().st_size / (1024**3):.2f} GB) "
            f"oraz {sample_tsv.name} - pomijam pobieranie i konwersje."
        )
        return {"sample_tsv": sample_tsv, "full_tsv": full_tsv}

    # Fast path: if per-month TSV files exist, stream-merge them without re-reading Parquet
    month_tsvs = [DATA_TSV_DIR / f"lichess_2015_{m.replace('=', '_')}.tsv" for m in SELECTED_MONTHS]
    if not force and all(p.exists() and p.stat().st_size > 0 for p in month_tsvs):
        print("[Dataset] Znaleziono gotowe pliki miesieczne TSV - scalam do jednego pliku...")
        with open(full_tsv, "wb") as f_out:
            for mp in month_tsvs:
                print(f" -> Dolaczam: {mp.name}")
                with open(mp, "rb") as f_in:
                    while True:
                        chunk = f_in.read(16 * 1024 * 1024)
                        if not chunk:
                            break
                        f_out.write(chunk)
        if not sample_ready:
            _create_sample_from_full(full_tsv, sample_tsv)
        print(f"[Dataset] Gotowe: {full_tsv} ({full_tsv.stat().st_size / (1024**3):.2f} GB).")
        return {"sample_tsv": sample_tsv, "full_tsv": full_tsv}

    # Full ETL path: download Parquet -> stream convert directly into 1 TSV + 10k sample
    ensure_raw_parquet_downloaded(force=force)

    sample_created = sample_ready and not force
    print(f"[Dataset] Konwertuje pliki Parquet do {full_tsv} (strumieniowo, batch=100 000)...")

    with open(full_tsv, "w", encoding="utf-8", newline="\n") as f_out:
        for month in SELECTED_MONTHS:
            parquet_files = _find_parquet_files_for_month(month)
            if not parquet_files:
                print(f"[UWAGA] Brak plikow Parquet dla {month}.")
                continue

            print(f"=== Miesiac: {month} ({len(parquet_files)} plikow parquet) ===")
            for ppath in parquet_files:
                print(f" -> Czytam: {ppath.name}")
                pf = pq.ParquetFile(str(ppath))
                for batch in pf.iter_batches(batch_size=100_000, columns=COLUMNS):
                    df = _clean_df_text(batch.to_pandas())

                    if not sample_created:
                        df.head(10_000).to_csv(
                            sample_tsv, sep="\t", index=False, header=False, lineterminator="\n"
                        )
                        print(f"    [OK] Utworzono probke: {sample_tsv} (10 000 wierszy).")
                        sample_created = True

                    df.to_csv(f_out, sep="\t", index=False, header=False, lineterminator="\n")

    size_gb = full_tsv.stat().st_size / (1024 ** 3)
    print(f"[Dataset] Zakonczono konwersje: {full_tsv} ({size_gb:.2f} GB).")
    return {"sample_tsv": sample_tsv, "full_tsv": full_tsv}
