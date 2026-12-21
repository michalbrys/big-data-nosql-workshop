# L1. Rozwiązanie wzorcowe

*Instrukcja: [README.md](README.md). Kod: [solution/](solution/), moduły pomocnicze: [starter/](starter/).*

## B1. Środowisko i dane

**Pakiety** (przypięte w obrazie kursu, [labs/environment](../environment/README.md)): `pyspark` 4.2, `polars`, `duckdb` z linii 2.0, `pandas`, `pyarrow`, `psutil`. Do tego Java 17.

Studenci dostają przed zajęciami katalog `starter/`: wspólny moduł z listą miesięcy i zakresem dat oraz gotowe narzędzia pomiaru. Rozwiązanie w `solution/` korzysta z tych samych modułów (`import use_starter` dopisuje `../starter` do `sys.path`):

| Plik | Zawartość |
|---|---|
| [`starter/common.py`](starter/common.py) | ścieżki, lista 12 miesięcy, kolumny, funkcje `files(n)` i `date_range(n)` |
| [`download_data.py`](../environment/download_data.py) (w `labs/environment`) | pobiera 12 plików i tabelę stref do `labs/data` (nagłówek `User-Agent` chroni przed odrzuceniem zapytań przez serwer) |
| [`l1_task0_spark.py`](solution/l1_task0_spark.py) | zadanie 0 |
| [`l1_task1_pandas.py`](solution/l1_task1_pandas.py) | zadanie 1 |
| [`l1_pandas.py`](solution/l1_pandas.py), [`l1_polars.py`](solution/l1_polars.py), [`l1_duckdb.py`](solution/l1_duckdb.py), [`l1_spark.py`](solution/l1_spark.py) | cztery implementacje zadania 2 |
| [`starter/run.py`](starter/run.py), [`starter/bench.py`](starter/bench.py), [`starter/compare.py`](starter/compare.py) | pomiar w osobnych procesach i kontrola zgodności; `run.py` importuje `l1_<narzędzie>.py` z bieżącego katalogu |

Dane trafiają do wspólnego katalogu `labs/data`, z którego korzysta też L2. Inną lokalizację wskazuje zmienna `BDA_DATA`.

## B2. Zadanie 0: start Sparka

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[*]").appName("L1")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
print(spark.version, spark.sparkContext.defaultParallelism)
```

`defaultParallelism` w trybie `local[*]` to liczba rdzeni (w codespace 4-core: 4). Pamięć drivera trzeba ustawić **przed** startem JVM. W działającym notatniku zmiana wymaga restartu jądra. W trybie lokalnym nie ma osobnych executorów: zadania wykonują wątki w JVM drivera.

## B3. Zadanie 1: rozpoznanie w pandas

Kod: [`l1_task1_pandas.py`](solution/l1_task1_pandas.py).

**Czego się spodziewać:**

- Jeden miesiąc to około **3,5 mln wierszy** i 19–20 kolumn. Liczby miesięczne wynikają ze średniej dziennej liczby kursów w TLC Industry Indicators.
- Anomalie są w danych naprawdę. Ujemne opłaty to zwykle korekty i spory, co widać po ich `payment_type`. Zerowy dystans zwykle oznacza anulowany kurs albo błąd taksometru. Pojedyncze rekordy mają daty z innych miesięcy, czasem sprzed lat. Wniosek: **filtr jakości jest częścią zapytania**, a nie kosmetyką.
- Średni napiwek przy gotówce (`payment_type = 2`) wychodzi niemal zerowy. Słownik danych TLC mówi wprost, że pole wypełnia się automatycznie dla napiwków kartą, a napiwków gotówkowych nie ma. To przykład cechy *veracity* z wykładu: dane mierzą coś innego, niż sugeruje nazwa kolumny.
- **Szacunek roku:** około 42,3 mln wierszy. Przy 19 kolumnach po 8 bajtów to już ok. **6,4 GB** samych danych. `pd.concat` robi do tego kopię, więc na laptopie z 8 GB RAM dostajemy `MemoryError` albo zabity proces. Te same dane, ale tylko 4 potrzebne kolumny, to ok. **1,2 GB**.

## B4. Zadanie 2: Pandas, Polars, DuckDB, Spark

Każdy moduł `l1_*.py` ma funkcję `query(n)`, która zwraca ramkę pandas z kolumnami `Borough`, `hour`, `trips`, `avg_fare`.

- **pandas** czyta zachłannie, więc kolumny trzeba wskazać samemu. Bez `columns=` wczytuje wszystkie. `keep_default_na=False` przy tabeli stref chroni dzielnicę `N/A`.
- **Polars (tryb lazy)** najpierw buduje plan. Dzięki temu z Parquetu czyta tylko potrzebne kolumny, filtr przesuwa jak najbliżej odczytu i liczy na wszystkich rdzeniach. Rzutowanie typów ujednolica pliki z różnych miesięcy.
- **DuckDB** liczy to samo w SQL wprost na plikach Parquet, bez ładowania ich do bazy. `union_by_name` dopasowuje kolumny po nazwie, gdy pliki różnią się schematem.
- **PySpark** wymaga dwóch ustawień, o których łatwo zapomnieć. Pamięć drivera trzeba ustawić przed startem JVM. Strefa czasowa sesji musi być UTC, żeby godzina odbioru wyszła taka jak w pandas.

### Pomiar i kontrola zgodności

`run.py` wykonuje jedno narzędzie dla `n` miesięcy w osobnym procesie i zapisuje wynik. `bench.py` mierzy czas całkowity i szczytową pamięć całego drzewa procesów, więc obejmuje też JVM Sparka. Awaria jednego narzędzia trafia do tabeli jako błąd, zamiast przerywać pomiary. `compare.py` sprawdza, czy wszystkie narzędzia dały identyczny wynik (kod wyjścia 1 przy rozbieżności).

Kolejność uruchomienia (rozwiązanie wzorcowe; studenci uruchamiają to samo z katalogu `starter/`, bez `../starter/`):

```bash
python labs/environment/download_data.py
cd labs/lab1/solution
python ../starter/bench.py       # 12 pomiarów: 4 narzędzia x (1, 3, 12 miesięcy)
python ../starter/compare.py 1 && python ../starter/compare.py 3 && python ../starter/compare.py 12
```

`BDA_MONTHS=1,3 python ../starter/bench.py` ogranicza pomiary do mniejszych skal, np. na szybką próbę przed zajęciami.

### Oczekiwany obraz wyników

Bezwzględne czasy zależą od sprzętu, dlatego przed zajęciami warto raz uruchomić `bench.py` w docelowym środowisku (codespace 4-core albo komputer z sali). Każdy pomiar dobrze jest powtórzyć 2–3 razy, bo pierwszy odczyt z zimnego dysku jest wolniejszy. Kształt wyników powinien wyglądać tak:

| Narzędzie | 1 miesiąc (~3,5 mln) | 3 miesiące (~10,7 mln) | 12 miesięcy (~42 mln) |
|---|---|---|---|
| pandas | działa | działa, pamięć rośnie liniowo z danymi | z 4 kolumnami zwykle się mieści, ale szczyt pamięci jest kilka razy większy od danych; wersja naiwna (wszystkie kolumny) pada na 8 GB |
| Polars | w czołówce | czas rośnie wolniej niż dane | działa przy małej pamięci |
| DuckDB | w czołówce | czas rośnie wolniej niż dane | działa; w razie potrzeby zrzuca dane na dysk |
| PySpark | najwolniejszy przez start JVM i planowanie | dystans do reszty maleje | działa stabilnie, ale na jednej maszynie zwykle wolniej niż Polars i DuckDB; wysoka pamięć całkowita przez JVM |

**Pomiar referencyjny** w obrazie kursu (GitHub Actions, 2 rdzenie, 7.12.2026). Po filtrze jakości zostaje 3 414 200, 10 458 696 i 40 908 712 przejazdów, a `compare.py` potwierdza zgodność wszystkich czterech narzędzi dla każdej skali:

| Narzędzie | 1 miesiąc: zapytanie / całość / pamięć | 3 miesiące | 12 miesięcy |
|---|---|---|---|
| pandas | 0,38 s / 0,81 s / 0,73 GB | 1,23 s / 1,70 s / 1,63 GB | 6,76 s / 7,19 s / 5,14 GB |
| Polars | 0,47 s / 0,76 s / 0,34 GB | 0,84 s / 1,12 s / 0,64 GB | 2,70 s / 3,12 s / 1,06 GB |
| DuckDB | 0,46 s / 0,66 s / 0,21 GB | 0,76 s / 1,02 s / 0,26 GB | 2,09 s / 2,35 s / 0,26 GB |
| PySpark | 7,94 s / 14,31 s / 1,49 GB | 11,06 s / 17,08 s / 1,52 GB | 23,22 s / 29,75 s / 1,49 GB |

Ten sam test w prawdziwym GitHub Codespace (4 rdzenie, 16 GB RAM, 7.12.2026, jeden przebieg bez powtórzeń):

| Narzędzie | 1 miesiąc: zapytanie / całość / pamięć | 3 miesiące | 12 miesięcy |
|---|---|---|---|
| pandas | 0,55 s / 1,15 s / 0,72 GB | 1,43 s / 1,97 s / 1,39 GB | 8,10 s / 8,58 s / 5,18 GB |
| Polars | 5,40 s / 5,82 s / 0,33 GB (zimny start) | 0,81 s / 1,16 s / 0,74 GB | 2,01 s / 2,30 s / 1,64 GB |
| DuckDB | 1,19 s / 1,46 s / 0,22 GB | 0,72 s / 0,94 s / 0,29 GB | 1,47 s / 1,69 s / 0,41 GB |
| PySpark | 8,52 s / 14,12 s / 1,46 GB | 10,34 s / 16,30 s / 2,17 GB | 19,70 s / 25,42 s / 2,61 GB |

Pierwszy pomiar dla 1 miesiąca jest zawyżony przez zimny dysk (widać to po Polars), więc na zajęciach warto powtórzyć go 2–3 razy i brać medianę.

pandas z 4 kolumnami mieści cały rok, ale jego szczyt pamięci (5,1 GB) rośnie z danymi i zbliża się do limitu laptopa z 8 GB, podczas gdy DuckDB zostaje przy 0,26 GB.

Wszystkie cztery wyniki muszą być **identyczne**. Rozbieżność prawie zawsze oznacza inny filtr, inną granicę przedziału dat (`<` a `<=`), przesuniętą strefę czasową w Sparku albo zgubioną dzielnicę `N/A`, opisaną w B5.

## B5. Częste problemy

| Objaw | Przyczyna i rozwiązanie |
|---|---|
| `UnsupportedClassVersionError` przy starcie Sparka | za stara Java; PySpark 4 wymaga Javy 17+ |
| Spark kończy się `OutOfMemoryError` | zwiększ `spark.driver.memory` przed startem sesji; w notatniku zrestartuj jądro |
| godziny w Sparku przesunięte o 1–2 h względem pandas | ustaw `spark.sql.session.timeZone` na `UTC` |
| w pandas brakuje dzielnicy `N/A` | `read_csv` zamienia napis `N/A` na brak danych; użyj `keep_default_na=False` |
| błąd typów przy łączeniu miesięcy | pliki różnią się schematem, np. od 2025 r. mają kolumnę `cbd_congestion_fee`; czytaj tylko potrzebne kolumny i rzutuj typy |
| jądro Jupytera „umiera” przy 12 miesiącach w pandas | to oczekiwany wynik eksperymentu; uruchamiaj pomiary przez `bench.py`, w osobnych procesach |
| pierwszy pomiar dużo wolniejszy od kolejnych | zimny cache dysku; powtórz pomiar 2–3 razy i podaj medianę |

# Źródła

- [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page): pliki Parquet, tabela stref, kolumna `cbd_congestion_fee` od 2025 r.
- [Słownik danych: żółte taksówki](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf): m.in. `tip_amount` bez napiwków gotówkowych.
- [TLC Industry Indicators](https://data.cityofnewyork.us/d/v6kb-cqej): średnia dzienna liczba kursów, z której wynikają szacunki 3,5 / 10,7 / 42,3 mln.
- [Instalacja PySpark 4.2](https://spark.apache.org/docs/4.2.0/api/python/getting_started/install.html): wymagania Javy i Pythona.
- J. Tigani, [Big Data is Dead](https://motherduck.com/blog/big-data-is-dead/), MotherDuck, 2023.
