# Big Data Chess Analytics — Apache Hadoop (HDFS + MapReduce) & MongoDB

Aplikacja w Pythonie do pobierania, czyszczenia, rozproszonego przetwarzania oraz analizy statystycznej zbioru partii szachowych **Lichess** (**7.73 GB**, ~11 mln gier) z wykorzystaniem **Apache Hadoop (HDFS + MapReduce / Hadoop Streaming)**, **web scrapingu** encyklopedii otwarć ECO z Wikipedii oraz dwóch baz **MongoDB** (lokalnej w Dockerze i chmurowej **MongoDB Atlas**) z wymuszonym szyfrowaniem **TLS** i uwierzytelnianiem **SCRAM-SHA-256**.

---

## Architektura i przepływ danych

```text
[1. Hugging Face: Lichess 2015]                 [2. Web Scraping: Wikipedia ECO]
  (src/dataset.py: Parquet -> TSV)                 (requests + BeautifulSoup4)
              │                                                 │
              ▼ 7.73 GB TSV                                     ▼ 500 kodów ECO (A00–E99)
  ┌───────────────────────┐                                     │ (rodziny A–E, nazwy, ruchy)
  │         HDFS          │                                     │
  │  (58 bloków x 128 MB) │                                     │
  └───────────┬───────────┘                                     │
              ▼                                                 │
  ┌───────────────────────┐                                     │
  │  Hadoop MapReduce (3x)│  (Hadoop Streaming / Python 3)      │
  │  + czyszczenie danych │                                     │
  │  + Hadoop Counters    │                                     │
  └───────────┬───────────┘                                     │
              │ agregaty + metadane jakości                     │
              ▼ (TLS + Auth, upsert)                            ▼ (TLS + Auth, upsert)
  ┌───────────────────────┐                       ┌───────────────────────────┐
  │  Lokalne MongoDB      │◄── join / wzbogacenie │   Chmura MongoDB Atlas    │
  │  (Docker, TLS + Auth) │──────────────────────►│   (M0 Free, TLS + Auth)   │
  │  • mr_openings        │                       │   • scraped_eco_catalog   │
  │  • mr_elo_time        │                       │   • enriched_openings     │
  │  • mr_elo_diff        │                       │   • eco_volume_summary    │
  │  • etl_metadata       │                       │   • mr_elo_time_summary   │
  └───────────┬───────────┘                       │   • mr_elo_diff_summary   │
              └────────────────────────┬──────────┴───────────────────────────┘
                                       ▼
                        ┌─────────────────────────────┐
                        │  Wizualizacja i podgląd     │
                        │  • Dashboard (Streamlit)    │
                        │  • MongoDB Compass (TLS)    │
                        │  • Hadoop UI (9870 / 8088)  │
                        └─────────────────────────────┘
```

### Zaimplementowane analizy statystyczne (Hadoop MapReduce)
1. **Skuteczność i charakterystyka otwarć szachowych (`openings`):** liczba gier, `%` wygranych białych/czarnych/remisów, średnie i odchylenie standardowe ELO oraz liczby posunięć (zliczanych regexem `^\d+\.$`, odrzucającym znaczniki zegarów).
2. **Wpływ rankingu i tempa gry na zakończenie partii (`elo_time`):** grupowanie wg przedziałów ELO (`<1200` do `2200+`) i kategorii tempa (`Bullet`, `Blitz`, `Rapid`, `Classical`) — odsetek przegranych na czas (`Time forfeit`), remisów oraz średnia długość partii.
3. **Kalibracja systemu Elo i przewaga pierwszego ruchu (`elo_diff`):** porównanie empirycznego wyniku punktowego białych z teoretycznym modelem Elo ($E = \frac{1}{1 + 10^{-\Delta/400}}$) dla przedziałów różnicy $\Delta\text{ELO} \in [-500, +500]$ oraz wyznaczenie ekwiwalentu przewagi białych w punktach ELO.

---

## Struktura projektu

```text
projekt1/
├── main.py                     # Główna aplikacja CLI (w tym komenda: run-all)
├── dashboard.py                # Interaktywny dashboard (Streamlit + Plotly)
├── requirements.txt            # Zależności Pythona
├── .env.example                # Szablon zmiennych środowiskowych
├── src/
│   ├── config.py               # Wczytywanie konfiguracji z .env
│   ├── certs.py                # Generator lokalnych certyfikatów TLS (CA + server.pem)
│   ├── docker_manager.py       # Sprawdzanie i uruchamianie kontenerów Docker + healthcheck
│   ├── dataset.py              # Pobranie Lichess (Parquet) i strumieniowa konwersja do TSV
│   ├── db.py                   # Połączenia TLS+Auth, indeksy, idempotentny bulk_upsert
│   ├── scraper.py              # Web scraper encyklopedii ECO z Wikipedii
│   └── hadoop_runner.py        # Zarządzanie HDFS, uruchamianie Hadoop Streaming i parser liczników
├── mapreduce/                  # 3 pary Mapper + Reducer (Hadoop Streaming, Python 3.5+)
│   ├── mapper_openings.py / reducer_openings.py
│   ├── mapper_elo_time.py / reducer_elo_time.py
│   └── mapper_elo_diff.py / reducer_elo_diff.py
└── docker-hadoop/
    ├── docker-compose.yml      # Klaster Hadoop 3.2.1 + lokalne MongoDB 7 (TLS + Auth)
    ├── mongo-init/init-mongo.js
    ├── namenode/Dockerfile     # Obraz NameNode z wbudowanym Python 3
    └── nodemanager/Dockerfile  # Obraz NodeManager z wbudowanym Python 3
```

---

## Uruchomienie od zera

### 1. Wymagania wstępne
* **Python 3.10+**
* **Docker Desktop** (uruchomiony)
* Darmowy klaster **MongoDB Atlas (M0 Free Tier)** z dodanym użytkownikiem bazy oraz `0.0.0.0/0` w *Network Access*.

### 2. Instalacja zależności i konfiguracja `.env`
```powershell
python -m pip install -r requirements.txt
Copy-Item .env.example .env
```
W pliku `.env` uzupełnij `MONGO_ATLAS_URI` swoim connection stringiem z MongoDB Atlas:
```env
MONGO_ATLAS_URI=mongodb+srv://<user>:<password>@cluster0.xxxxx.mongodb.net/?retryWrites=true&w=majority
```

### 3. Uruchomienie całego pipeline'u jedną komendą
```powershell
python main.py run-all --mode full
```
Polecenie wykonuje po kolei (idempotentnie — gotowe etapy są automatycznie pomijane):
1. Wygenerowanie certyfikatów TLS (`certs/ca.pem`, `certs/server.pem`), jeśli ich brak.
2. Podniesienie kontenerów Dockera (Hadoop + lokalne MongoDB z TLS) i oczekiwanie na gotowość.
3. Weryfikację połączeń TLS i uwierzytelniania w obu bazach MongoDB.
4. Pobranie danych Lichess (styczeń–czerwiec 2015) z Hugging Face i konwersję do jednego pliku `lichess_tsv/lichess_2015_6_months.tsv` (7.73 GB) + `probka.tsv`.
5. Wgranie danych do HDFS (`/user/root/chess_input/`).
6. Web scraping 500 kodów ECO z Wikipedii i zapis do MongoDB Atlas oraz lokalnie.
7. Uruchomienie 3 zadań Hadoop MapReduce i zapis agregatów oraz liczników jakości danych (`DataQuality`) do lokalnego MongoDB.
8. Połączenie wyników MapReduce z kodami ECO i synchronizację do MongoDB Atlas.

*(Dodanie flagi `--dashboard` uruchomi na końcu automatycznie dashboard Streamlit).*

### 4. Uruchomienie samego dashboardu
```powershell
python -m streamlit run dashboard.py
```
Dashboard dostępny jest pod adresem `http://localhost:8501`.

---

## Poszczególne komendy i weryfikacja

Każdy etap pipeline'u można też uruchomić osobno:

| Komenda | Działanie |
| :--- | :--- |
| `python main.py run-all --mode full` | Pełny pipeline od zera na zbiorze 7.73 GB |
| `python main.py run-all --mode sample` | Pełny pipeline w trybie testowym na próbce 10 tys. wierszy (~45 s) |
| `python main.py setup-certs` | Wygenerowanie certyfikatów TLS dla lokalnego MongoDB |
| `python main.py prepare-data --mode full` | Pobranie Parquet z Hugging Face i konwersja do TSV |
| `python main.py init-hdfs --mode all` | Idempotentny import plików TSV do HDFS |
| `python main.py verify-security` | Test odrzucania braku TLS/auth oraz poprawności TLS + Auth w obu bazach |
| `python main.py scrape --target both` | Web scraping 500 kodów ECO z Wikipedii + idempotentny upsert |
| `python main.py run-mr --mode full` | Uruchomienie 3 zadań MapReduce na pełnych 7.73 GB |
| `python main.py run-mr --mode sample` | Szybki test 3 zadań MapReduce na próbce (`chess_demo`) |
| `python main.py sync-cloud --mode full` | Połączenie agregatów z kodami ECO i wysyłka do MongoDB Atlas |
| `python main.py status` | Wyświetlenie liczby dokumentów we wszystkich kolekcjach obu baz |
| `python main.py reset` | Reset baz MongoDB (lokalna + Atlas), wolumenów HDFS i `output/` |
| `python main.py reset --all --yes` | Pełny reset od totalnego zera (wszystkie bazy, HDFS, certyfikaty, TSV i Parquet) |

### Resetowanie środowiska (uruchomienie od zera)

Komenda `python main.py reset` domyślnie czyści:
* wszystkie kolekcje w chmurze **MongoDB Atlas** (`chess_cloud`),
* kontenery i wolumeny Dockera (`docker compose down -v`), czyli cały **HDFS** oraz całe **lokalne MongoDB**,
* katalog `output/` (lokalna kopia zapasowa scrapera).

Dostępne opcje komendy `reset`:
* `--with-certs` — usuwa dodatkowo katalog `certs/` (ponowne wygenerowanie certyfikatów TLS przy starcie),
* `--with-tsv` — usuwa dodatkowo katalog `lichess_tsv/` (ponowna konwersja Parquet $\to$ TSV bez ponownego pobierania z Hugging Face),
* `--with-raw-data` — usuwa dodatkowo katalog `lichess_data/` (ponowne pobranie 6 miesięcy Parquet z Hugging Face),
* `--all` — **pełny reset** (łączy wszystkie powyższe opcje — usuwa bazy, HDFS, certyfikaty, TSV oraz surowe pliki Parquet),
* `--yes` — pomija interaktywne potwierdzenie `TAK`.

Przykłady:
```powershell
# Reset samego klastra Hadoop (HDFS) i obu baz MongoDB (zostawia pobrane pliki lokalne)
python main.py reset --yes

# Reset klastra, baz oraz certyfikatów TLS i plików TSV (test konwersji bez ponownego pobierania z sieci)
python main.py reset --with-certs --with-tsv --yes

# Pełny reset od totalnego zera (usuwa absolutnie wszystko)
python main.py reset --all --yes

# Ponowne uruchomienie całego projektu po resecie
python main.py run-all --mode full
```

### Panele Web UI
* **HDFS NameNode (bloki 128 MB):** `http://localhost:9870` (*Utilities $\to$ Browse the file system $\to$ `/user/root/chess_input`*)
* **YARN ResourceManager (zadania MapReduce):** `http://localhost:8088`
* **YARN HistoryServer:** `http://localhost:8188`
* **Dashboard Streamlit:** `http://localhost:8501`

### Test idempotentności (brak duplikatów)
Dwukrotne uruchomienie zapisu:
```powershell
python main.py scrape --target atlas
python main.py scrape --target atlas
```
Za drugim razem statystyki zapisu zwrócą: `upserted: 0, matched: 500, modified: 0, collection_count: 500`.

### Podłączenie w MongoDB Compass
* **Lokalna baza (TLS):**
  * URI: `mongodb://chess_user:ChessLocalPass2026!@localhost:27017/?authSource=admin`
  * W *Advanced Connection Options $\to$ TLS/SSL*: ustaw **TLS = On** i wskaż plik `certs/ca.pem`.
* **Chmura MongoDB Atlas:**
  * Użyj tego samego `MONGO_ATLAS_URI`, który znajduje się w pliku `.env`.

---

## Zatrzymywanie i wznawianie Dockera

Zatrzymanie kontenerów **bez utraty danych w HDFS i MongoDB**:
```powershell
docker compose -f docker-hadoop/docker-compose.yml stop
```
*(Nie używaj flagi `-v` przy `docker compose down`, ponieważ usuwa ona wolumeny z danymi HDFS i MongoDB).*

Ponowne uruchomienie kontenerów:
```powershell
docker compose -f docker-hadoop/docker-compose.yml --env-file .env up -d
```
