# Uber kontra żółta taksówka — kto zarabia na kursie w Nowym Jorku?

Projekt zaliczeniowy, przedmiot **Wstęp do BIG DATA – lab** (temat 13).
**Autor:** Mykhailo Fedysh · nr albumu: **22643** · kierunek: Informatyka, specjalizacja Technologie Webowe i Internet rzeczy.

**Repozytorium (prywatne):** https://github.com/mehhas19/projekt-bigdata-fedysh

## Pytanie badawcze

Jaką część opłaty pasażera zatrzymuje platforma (Uber, Lyft), ile dostaje kierowca, jak długo czeka pasażer — i jak wygląda to
na tle żółtej taksówki? Czy opady zmieniają ten obraz? (styczeń–marzec 2025, Nowy Jork)

## Dane

| Źródło | Zawartość | Licencja |
|---|---|---|
| [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) — High Volume FHV | ≈ 60 mln kursów Ubera i Lyfta (I–III 2025) | dane publiczne NYC (NYC Open Data Terms of Use) |
| NYC TLC — Yellow Taxi | kursy żółtych taksówek (I–III 2025) | j.w. |
| NYC TLC — Taxi Zone Lookup | strefa → dzielnica | j.w. |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) (ERA5) | godzinowa pogoda w centrum Manhattanu | CC BY 4.0 |

Dane **nie są** w repozytorium (`data/` w `.gitignore`) — notatnik `01_pozyskanie.py` pobiera je automatycznie (~1,5 GB, wznawialnie).

## Uruchomienie (macOS / Linux / Windows)

```bash
# wymagany: uv (https://docs.astral.sh/uv/)
uv sync                                   # tworzy .venv z uv.lock (Python 3.14)
uv run marimo edit notebooks/01_pozyskanie.py   # pobranie danych
uv run marimo edit notebooks/02_jakosc.py       # raport jakości + dane robocze (Parquet)
uv run marimo edit notebooks/03_analiza.py      # analiza, wykresy, wnioski
uv run marimo run  notebooks/04_aplikacja.py    # aplikacja z filtrami
```

Notatniki uruchamiamy po kolei — każdy czyta wyniki poprzedniego z `data/`. Orientacyjne czasy na MacBooku M1 Pro:
pobieranie kilka minut, `02` kilka minut (jednorazowo), `03` kilkanaście–kilkadziesiąt sekund na agregację.

## Struktura

```
notebooks/
  01_pozyskanie.py    pobranie TLC + pogody, liczba rekordów (≥ 10 mln)
  02_jakosc.py        raport jakości przed/po, dane robocze (Parquet), pomiar
  03_analiza.py       analiza, 4 wykresy (Altair), weryfikacja DuckDB, wnioski
  04_aplikacja.py     marimo run — aplikacja z filtrami (element dodatkowy)
data/raw/             surowe pliki (poza repo)
data/processed/       Parquet roboczy (partycje month=…) + agregaty agg_*.parquet
pyproject.toml, uv.lock, .python-version
```

## Decyzje techniczne

- **DuckDB** do raportu jakości i zapisu: SQL bezpośrednio na Parquet, `memory_limit` + *spill* na dysk, brak wczytywania 60 mln wierszy do Pythona.
- **Polars lazy + `engine="streaming"`** do analizy; jedna agregacja do małej kostki (miesiąc × firma × dzielnica × dzień × godzina) z sumami i licznościami,
  z których liczymy wskaźniki ważone. Mediany/percentyle osobno (nie składają się z sum).
- **Parquet**: zstd, partycje Hive po miesiącu, sortowanie po `pickup_datetime`, wąskie typy (SMALLINT/FLOAT/INTEGER), tylko potrzebne kolumny.
- **Weryfikacja**: kluczowe wskaźniki liczone drugi raz w DuckDB i porównywane `assert`-ami (03, sekcja 5).
- **Pomiar** (02, sekcja 6): surowe pliki + join vs dane robocze, rozmiar na dysku, pamięć wczytania *eager*.
- **Element dodatkowy**: integracja z pogodą przez `join_asof` + aplikacja `marimo run`.

## Wyniki i ograniczenia

Konkretne liczby (udział platformy, wypłata, oczekiwanie, porównanie z żółtą taksówką, wpływ opadów) generują się w notatniku
`03_analiza.py`, sekcja „Wnioski” — z aktualnych danych, więc nie rozjeżdżają się z kodem. Ograniczenia opisane tamże:
`driver_pay` bez kosztów kierowcy, brak wypłaty w danych żółtej taksówki, tylko 3 zimowe miesiące, pogoda z jednego punktu, korelacje ≠ przyczyny.

## Wykorzystanie AI

**Narzędzie:** Claude (Anthropic), asystent AI w aplikacji desktopowej — używany do pisania kodu i tekstów pomocniczych.

**Do czego użyłem:**

- wybór struktury projektu i podział na notatniki (01 pozyskanie → 04 aplikacja);
- szkic kodu notatników: pobieranie danych, zapytania DuckDB i Polars, wykresy Altair, aplikacja `marimo run`;
- szkic reguł jakości danych (zakresy wartości, flagi) i szkic tekstu README oraz wniosków.

**Przykładowe polecenia (prompty):**

1. „Mam wybrany temat 13 (Uber kontra żółta taksówka, dane NYC TLC HVFHV i Yellow). Zaplanuj projekt zaliczeniowy w marimo + uv:
   pozyskanie danych, raport jakości przed/po, Parquet, analiza, min. 3 wykresy, wnioski. Dane: styczeń–marzec 2025.”
2. „Napisz notatnik marimo z raportem jakości HVFHV w DuckDB: reguły (opłata ≤ 0, dystans, czas kursu, kurs przed zamówieniem),
   liczby przed/po oraz zapis do Parquet z partycjami po miesiącu i kompresją zstd.”
3. „Dodaj integrację z pogodą Open-Meteo przez `join_asof` i wykres porównujący oczekiwanie na Ubera przy opadach i bez.”

**Co zrobiłem sam:** wybór tematu i pytania badawczego; uruchomienie wszystkich notatników na własnym laptopie 
i sprawdzenie wyników — m.in. zgodności Polars z DuckDB (`assert` w notatniku 03) i liczb w raporcie jakości; diagnozę i poprawę błędów
po uruchomieniu (np. `AttributeError: fetchone()` w nowej wersji DuckDB — zmiana na `fetchall()`); decyzję o zakresie danych
(3 miesiące 2025) i o elementach dodatkowych (integracja z pogodą + aplikacja `marimo run`).

**Weryfikacja:** wyniki kluczowych wskaźników (liczba kursów, udział platformy, mediana) liczone drugi raz w DuckDB i porównywane z Polars;
reguły jakości zweryfikowane na rzeczywistych liczbach z danych.

Za każdą linię kodu i każdą liczbę w projekcie odpowiadam — potrafię je wyjaśnić na obronie. Dane nie były generowane przez AI: pochodzą z publicznych źródeł (NYC TLC, Open-Meteo).
