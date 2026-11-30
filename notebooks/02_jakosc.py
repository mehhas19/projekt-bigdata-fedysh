import marimo

__generated_with = "0.25.1"
app = marimo.App(width="medium", app_title="02 – Jakość danych")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # 02 — Raport jakości i dane robocze

    Na **surowych** plikach (60 mln kursów) sprawdzamy braki, duplikaty, wartości spoza zakresu i niespójne czasy,
    pokazujemy liczby **przed i po** poprawkach i ich wpływ na wynik, a potem zapisujemy **dane robocze** do
    `data/processed/` (Parquet, zstd, partycje Hive `month=RRRR-MM`).

    Narzędzie: **DuckDB** — SQL bezpośrednio na plikach Parquet, z limitem pamięci i zapisem na dysk (*spill*),
    gdy dane się nie mieszczą. Nic nie wczytujemy w całości do pamięci Pythona.
    """)
    return


@app.cell
def _():
    import marimo as mo
    import os
    import time
    import altair as alt
    import duckdb
    import polars as pl

    return alt, duckdb, mo, os, pl, time


@app.cell
def _(mo):
    ROOT = mo.notebook_dir().parent
    RAW = ROOT / "data" / "raw"
    PROC = ROOT / "data" / "processed"
    TMP = ROOT / "data" / "tmp"
    PROC.mkdir(parents=True, exist_ok=True)
    TMP.mkdir(parents=True, exist_ok=True)
    MONTHS = ["2025-01", "2025-02", "2025-03"]
    _missing = [m for m in MONTHS if not (RAW / f"fhvhv_tripdata_{m}.parquet").exists()]
    mo.stop(bool(_missing), mo.callout(mo.md(f"Brak plików {_missing} — uruchom najpierw `01_pozyskanie.py`."), kind="danger"))
    return MONTHS, PROC, RAW, TMP


@app.cell
def _(RAW, TMP, duckdb, os):
    con = duckdb.connect()
    con.sql("SET memory_limit = '4GB'")
    con.sql(f"SET threads = {os.cpu_count()}")
    con.sql(f"SET temp_directory = '{TMP.as_posix()}'")
    con.sql("SET preserve_insertion_order = false")  # mniej pamięci przy dużych COPY

    HV_GLOB = (RAW / "fhvhv_tripdata_*.parquet").as_posix()
    YE_GLOB = (RAW / "yellow_tripdata_*.parquet").as_posix()
    con.sql(f"CREATE OR REPLACE VIEW raw_hv AS SELECT * FROM read_parquet('{HV_GLOB}', union_by_name = true)")
    con.sql(f"CREATE OR REPLACE VIEW raw_ye AS SELECT * FROM read_parquet('{YE_GLOB}', union_by_name = true)")
    con.sql(f"CREATE OR REPLACE TABLE zones AS SELECT * FROM read_csv_auto('{(RAW / 'taxi_zone_lookup.csv').as_posix()}')")
    return (con,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Profil surowych danych HVFHV

    Liczba wierszy, firmy i braki w kolumnach, których potrzebuje analiza.
    """)
    return


@app.cell
def _(con):
    hv_firms = con.sql("""
        SELECT hvfhs_license_num, count(*) AS kursy,
               CASE hvfhs_license_num WHEN 'HV0003' THEN 'Uber' WHEN 'HV0005' THEN 'Lyft' ELSE 'inna' END AS firma
        FROM raw_hv GROUP BY 1 ORDER BY 2 DESC
    """).pl()
    hv_firms
    return


@app.cell
def _(con, pl):
    KEY_COLS = [
        "hvfhs_license_num", "request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime",
        "PULocationID", "DOLocationID", "trip_miles", "trip_time", "base_passenger_fare", "driver_pay", "tips",
    ]
    _sel = ", ".join(f"sum(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END) AS {c}" for c in KEY_COLS)
    hv_nulls = con.sql(f"SELECT count(*) AS wiersze, {_sel} FROM raw_hv").pl()
    hv_nulls.unpivot(index="wiersze", variable_name="kolumna", value_name="braki").with_columns(
        (100 * pl.col("braki") / pl.col("wiersze"))
        .round(3)
        .alias("braki_proc")
    )
    return (KEY_COLS,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    `on_scene_datetime` ma dużo braków (część baz go nie raportuje), dlatego **czas oczekiwania** liczymy jako
    `pickup_datetime − request_datetime` (zamówienie → start kursu), które są wypełnione prawie zawsze.

    ## 2. Reguły jakości

    Każda reguła to warunek SQL. Reguły z akcją **usuń** odrzucają rekord z danych roboczych;
    reguły z akcją **oznacz** zostawiają rekord, ale zapisują flagę (rekord jest poprawny, lecz nietypowy).
    """)
    return


@app.cell
def _(pl):
    HV_RULES = [
        # (nazwa, warunek SQL, akcja, uzasadnienie)
        ("inna_firma", "hvfhs_license_num NOT IN ('HV0003', 'HV0005')", "usuń", "analizujemy tylko Ubera i Lyfta"),
        ("brak_kluczowych", "base_passenger_fare IS NULL OR driver_pay IS NULL OR pickup_datetime IS NULL "
                            "OR request_datetime IS NULL OR PULocationID IS NULL", "usuń", "bez tych pól nie policzymy metryk"),
        ("oplata_niedodatnia", "base_passenger_fare <= 0", "usuń", "udział platformy = dzielenie przez opłatę"),
        ("oplata_skrajna", "base_passenger_fare > 1000", "usuń", "kurs po mieście za > 1000 $ to błąd"),
        ("wyplata_ujemna", "driver_pay < 0", "usuń", "ujemna wypłata kierowcy nie ma sensu"),
        ("dystans_zly", "trip_miles <= 0 OR trip_miles > 200", "usuń", "0 mil lub > 200 mil w mieście"),
        ("czas_kursu_zly", "trip_time <= 0 OR trip_time > 6 * 3600", "usuń", "kurs 0 s lub > 6 h"),
        ("koniec_przed_startem", "dropoff_datetime <= pickup_datetime", "usuń", "odwrócone czasy kursu"),
        ("start_przed_zamowieniem", "pickup_datetime < request_datetime", "usuń", "kurs nie może ruszyć przed zamówieniem"),
        ("poza_zakresem_dat", "pickup_datetime < TIMESTAMP '2025-01-01' OR pickup_datetime >= TIMESTAMP '2025-04-01'",
         "usuń", "rekord spoza pobranych miesięcy"),
        ("oczekiwanie_ponad_2h", "date_diff('second', request_datetime, pickup_datetime) > 7200",
         "oznacz", "najczęściej rezerwacje z wyprzedzeniem — pomijamy tylko w statystyce oczekiwania"),
        ("wyplata_wieksza_niz_oplata", "driver_pay > base_passenger_fare", "oznacz",
         "platforma dopłaca kierowcy (np. promocje) — poprawne, ale ujemny udział platformy"),
    ]
    REMOVE_PRED = "coalesce(" + " OR ".join(f"({r[1]})" for r in HV_RULES if r[2] == "usuń") + ", false)"
    hv_rules_df = pl.DataFrame(
        {"regula": [r[0] for r in HV_RULES], "warunek": [r[1] for r in HV_RULES],
         "akcja": [r[2] for r in HV_RULES], "uzasadnienie": [r[3] for r in HV_RULES]}
    )
    return HV_RULES, REMOVE_PRED


@app.cell
def _(HV_RULES, con, mo, pl, time):
    # jedno przejście po 60 mln wierszy: dla każdej reguły liczba rekordów, które ją łamią
    _sel = ", ".join(f"sum(CASE WHEN {r[1]} THEN 1 ELSE 0 END) AS {r[0]}" for r in HV_RULES)
    _t0 = time.perf_counter()
    with mo.status.spinner(title="Sprawdzanie reguł na całym zbiorze…"):
        _cnt = con.sql(f"SELECT count(*) AS wiersze, {_sel} FROM raw_hv").pl()
    _total = int(_cnt["wiersze"][0])
    hv_rule_counts = pl.DataFrame(
        {
            "regula": [r[0] for r in HV_RULES],
            "akcja": [r[2] for r in HV_RULES],
            "rekordy": [int(_cnt[r[0]][0]) for r in HV_RULES],
            "uzasadnienie": [r[3] for r in HV_RULES],
        }
    ).with_columns((100 * pl.col("rekordy") / _total).round(4).alias("proc"))
    hv_total_raw = _total
    mo.vstack([mo.md(f"Sprawdzono **{_total:,}** wierszy w **{time.perf_counter() - _t0:.1f} s**."), hv_rule_counts])
    return hv_rule_counts, hv_total_raw


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Duplikaty

    Ten sam kurs zapisany dwa razy: identyczna firma, czasy, strefy, opłata, wypłata i dystans.
    """)
    return


@app.cell
def _(con, hv_total_raw, mo):
    with mo.status.spinner(title="Liczenie duplikatów…"):
        _distinct = con.sql("""
            SELECT count(*) FROM (
                SELECT DISTINCT hvfhs_license_num, request_datetime, pickup_datetime, dropoff_datetime,
                       PULocationID, DOLocationID, base_passenger_fare, driver_pay, trip_miles
                FROM raw_hv)
        """).fetchall()[0][0]
    hv_duplicates = hv_total_raw - int(_distinct)
    mo.md(f"Duplikatów: **{hv_duplicates:,}** ({100 * hv_duplicates / hv_total_raw:.4f}% wierszy) — w danych roboczych zostawiamy po jednym.")
    return (hv_duplicates,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Zapis danych roboczych (Parquet)

    Decyzje formatu (uzasadnienie — Lab 4 i 5):

    | decyzja | dlaczego |
    |---|---|
    | tylko **potrzebne kolumny** (18 z 24) + kolumny wyliczone (`wait_s`, `take_rate`, dzielnica) | mniej danych do czytania; metryki liczone raz |
    | **partycje Hive `month=RRRR-MM`** | zapytania o jeden miesiąc czytają 1 z 3 katalogów (*partition pruning*); 3 pliki po ~20 mln — nie problem „wielu małych plików” |
    | w pliku **sortowanie po `pickup_datetime`** | statystyki min/max grup wierszy pozwalają pomijać grupy przy filtrach po czasie |
    | **zstd**, grupy wierszy po 1 mln | dobra kompresja przy szybkim odczycie |
    | typy: `SMALLINT` dla stref, `FLOAT` dla mil, `INTEGER` dla sekund, firma jako tekst (słownik w Parquet) | mniej bajtów na rekord; kwoty zostają `DOUBLE`, bo sumujemy miliony wartości |

    Dzielnicę (`pu_borough`) dołączamy już tutaj ze słownika stref, żeby analiza nie robiła tego za każdym razem.
    Zapis jest **buforowany**: istniejący plik miesiąca nie jest liczony drugi raz (usuń `data/processed`, aby przeliczyć).
    """)
    return


@app.cell
def _(MONTHS, PROC, RAW, REMOVE_PRED, con, mo, time):
    _written = {}
    for _mm in mo.status.progress_bar(MONTHS, title="Zapis HVFHV do data/processed/hvfhv", show_eta=True):
        _out = PROC / "hvfhv" / f"month={_mm}" / "part-0.parquet"
        if _out.exists():
            _written[_mm] = "już był"
            continue
        _out.parent.mkdir(parents=True, exist_ok=True)
        _tmp = _out.with_name("part-0.parquet.tmp")
        _src = (RAW / f"fhvhv_tripdata_{_mm}.parquet").as_posix()
        _t0 = time.perf_counter()
        con.sql(f"""
            COPY (
                SELECT DISTINCT
                    CASE r.hvfhs_license_num WHEN 'HV0003' THEN 'Uber' ELSE 'Lyft' END AS firma,
                    r.request_datetime, r.pickup_datetime, r.dropoff_datetime,
                    CAST(r.PULocationID AS SMALLINT) AS pu_id,
                    CAST(r.DOLocationID AS SMALLINT) AS do_id,
                    z.Borough AS pu_borough,
                    CAST(r.trip_miles AS FLOAT) AS trip_miles,
                    CAST(r.trip_time AS INTEGER) AS trip_time_s,
                    r.base_passenger_fare, r.driver_pay, r.tips, r.tolls,
                    r.congestion_surcharge, r.airport_fee,
                    CAST(date_diff('second', r.request_datetime, r.pickup_datetime) AS INTEGER) AS wait_s,
                    (r.base_passenger_fare - r.driver_pay) / r.base_passenger_fare AS take_rate,
                    coalesce(date_diff('second', r.request_datetime, r.pickup_datetime) > 7200, false) AS flag_dlugie_oczekiwanie,
                    coalesce(r.driver_pay > r.base_passenger_fare, false) AS flag_wyplata_gt_oplata
                FROM read_parquet('{_src}') r
                LEFT JOIN zones z ON CAST(r.PULocationID AS INTEGER) = z.LocationID
                WHERE NOT {REMOVE_PRED.replace('(hvfhs', '(r.hvfhs')}
                ORDER BY r.pickup_datetime
            ) TO '{_tmp.as_posix()}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)
        """)
        _tmp.rename(_out)
        _written[_mm] = f"zapisano w {time.perf_counter() - _t0:.0f} s"
    hv_written = _written
    hv_written
    return (hv_written,)


@app.cell
def _(MONTHS, PROC, RAW, con, mo, time):
    # żółte taksówki: prostsze reguły (brak wypłaty kierowcy w danych)
    YE_REMOVE = """coalesce(
        (fare_amount IS NULL OR fare_amount <= 0 OR fare_amount > 1000)
        OR (trip_distance IS NULL OR trip_distance <= 0 OR trip_distance > 200)
        OR (tpep_dropoff_datetime <= tpep_pickup_datetime)
        OR (date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) > 6 * 3600)
        OR (tpep_pickup_datetime < TIMESTAMP '2025-01-01' OR tpep_pickup_datetime >= TIMESTAMP '2025-04-01')
    , false)"""
    _written = {}
    for _mm in mo.status.progress_bar(MONTHS, title="Zapis Yellow do data/processed/yellow"):
        _out = PROC / "yellow" / f"month={_mm}" / "part-0.parquet"
        if _out.exists():
            _written[_mm] = "już był"
            continue
        _out.parent.mkdir(parents=True, exist_ok=True)
        _tmp = _out.with_name("part-0.parquet.tmp")
        _src = (RAW / f"yellow_tripdata_{_mm}.parquet").as_posix()
        _t0 = time.perf_counter()
        con.sql(f"""
            COPY (
                SELECT
                    y.tpep_pickup_datetime AS pickup_datetime,
                    y.tpep_dropoff_datetime AS dropoff_datetime,
                    CAST(y.PULocationID AS SMALLINT) AS pu_id,
                    z.Borough AS pu_borough,
                    CAST(y.trip_distance AS FLOAT) AS trip_miles,
                    y.fare_amount, y.tip_amount, y.total_amount,
                    CAST(y.payment_type AS SMALLINT) AS payment_type
                FROM read_parquet('{_src}') y
                LEFT JOIN zones z ON CAST(y.PULocationID AS INTEGER) = z.LocationID
                WHERE NOT {YE_REMOVE}
                ORDER BY y.tpep_pickup_datetime
            ) TO '{_tmp.as_posix()}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)
        """)
        _tmp.rename(_out)
        _written[_mm] = f"zapisano w {time.perf_counter() - _t0:.0f} s"
    ye_written = _written
    ye_written
    return YE_REMOVE, ye_written


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. Przed i po: jak czyszczenie zmienia wyniki?
    """)
    return


@app.cell
def _(PROC, con, hv_written, ye_written):
    _ = (hv_written, ye_written)
    con.sql(f"""CREATE OR REPLACE VIEW hv AS SELECT * FROM read_parquet('{(PROC / "hvfhv" / "**" / "*.parquet").as_posix()}', hive_partitioning = true)""")
    con.sql(f"""CREATE OR REPLACE VIEW ye AS SELECT * FROM read_parquet('{(PROC / "yellow" / "**" / "*.parquet").as_posix()}', hive_partitioning = true)""")
    _before = con.sql("""
        SELECT 'przed (surowe, Uber+Lyft)' AS etap, count(*) AS kursy,
               1 - sum(driver_pay) / sum(base_passenger_fare) AS udzial_platformy,
               median(base_passenger_fare) AS mediana_oplaty,
               avg(base_passenger_fare) AS srednia_oplaty,
               median(date_diff('second', request_datetime, pickup_datetime)) AS mediana_oczekiwania_s,
               avg(date_diff('second', request_datetime, pickup_datetime)) AS srednie_oczekiwanie_s
        FROM raw_hv WHERE hvfhs_license_num IN ('HV0003', 'HV0005')
    """).pl()
    _after = con.sql("""
        SELECT 'po (dane robocze)' AS etap, count(*) AS kursy,
               1 - sum(driver_pay) / sum(base_passenger_fare) AS udzial_platformy,
               median(base_passenger_fare) AS mediana_oplaty,
               avg(base_passenger_fare) AS srednia_oplaty,
               median(wait_s) FILTER (WHERE NOT flag_dlugie_oczekiwanie) AS mediana_oczekiwania_s,
               avg(wait_s) FILTER (WHERE NOT flag_dlugie_oczekiwanie) AS srednie_oczekiwanie_s
        FROM hv
    """).pl()
    before_after = _before.vstack(_after.cast(_before.schema))
    before_after
    return (before_after,)


@app.cell
def _(before_after, hv_duplicates, hv_rule_counts, mo, pl):
    _b, _a = before_after.row(0, named=True), before_after.row(1, named=True)
    _removed = _b["kursy"] - _a["kursy"]
    _flags = hv_rule_counts.filter(pl.col("akcja") == "oznacz")
    mo.md(f"""
    **Podsumowanie poprawek (HVFHV):**

    - usunięto **{_removed:,}** kursów ({100 * _removed / _b['kursy']:.3f}%), w tym **{hv_duplicates:,}** duplikatów;
    - oznaczono flagą: {", ".join(f"**{r['regula']}** = {r['rekordy']:,}" for r in _flags.iter_rows(named=True))};
    - udział platformy: **{100 * _b['udzial_platformy']:.2f}% → {100 * _a['udzial_platformy']:.2f}%**;
    - średnia opłata: **{_b['srednia_oplaty']:.2f} $ → {_a['srednia_oplaty']:.2f} $** (mediana {_b['mediana_oplaty']:.2f} $ → {_a['mediana_oplaty']:.2f} $);
    - średnie oczekiwanie: **{_b['srednie_oczekiwanie_s'] / 60:.1f} → {_a['srednie_oczekiwanie_s'] / 60:.1f} min**
      (mediana {_b['mediana_oczekiwania_s'] / 60:.1f} → {_a['mediana_oczekiwania_s'] / 60:.1f} min).

    Mediana prawie się nie zmienia, a **średnia oczekiwania** reaguje na kilka rezerwacji z wielogodzinnym wyprzedzeniem —
    dlatego w analizie raportujemy medianę i percentyle, a rezerwacje (> 2 h) pomijamy w statystyce oczekiwania.
    """)
    return


@app.cell
def _(YE_REMOVE, con, pl):
    _raw = con.sql(f"""
        SELECT count(*) AS surowe,
               sum(CASE WHEN {YE_REMOVE} THEN 1 ELSE 0 END) AS usuniete,
               sum(CASE WHEN payment_type = 2 THEN 1 ELSE 0 END) AS gotowka
        FROM raw_ye
    """).pl()
    _clean = con.sql("SELECT count(*) AS po FROM ye").fetchall()[0][0]
    ye_quality = _raw.with_columns(pl.lit(_clean).alias("po_czyszczeniu"))
    ye_quality
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Uwaga dla żółtych taksówek: przy płatności **gotówką** (`payment_type = 2`) napiwek nie jest rejestrowany
    (`tip_amount = 0`). Porównując napiwki, używamy więc tylko płatności kartą (`payment_type = 1`).

    ## 6. Pomiar: czy przetworzony Parquet się opłaca?

    To samo pytanie — *mediana udziału platformy Ubera w marcu na Manhattanie* — liczone na **surowych** plikach
    (trzeba dołączyć słownik stref i przeliczyć metrykę) oraz na **danych roboczych** (partycja `month=2025-03`, gotowe kolumny).
    Do tego rozmiar na dysku i pamięć ramki wczytanej *eager* w Polars.
    """)
    return


@app.cell
def _(mo):
    bench_btn = mo.ui.run_button(label="▶ Uruchom pomiar (ok. 1 min)")
    bench_btn
    return (bench_btn,)


@app.cell
def _(MONTHS, PROC, RAW, bench_btn, con, hv_written, mo, pl, time):
    mo.stop(not bench_btn.value, mo.md("_Kliknij **▶ Uruchom pomiar**._"))
    _ = hv_written
    _rows = []

    _t0 = time.perf_counter()
    _v1 = con.sql(f"""
        SELECT median((r.base_passenger_fare - r.driver_pay) / r.base_passenger_fare)
        FROM read_parquet('{(RAW / "fhvhv_tripdata_*.parquet").as_posix()}', union_by_name = true) r
        JOIN zones z ON CAST(r.PULocationID AS INTEGER) = z.LocationID
        WHERE r.hvfhs_license_num = 'HV0003' AND z.Borough = 'Manhattan' AND r.base_passenger_fare > 0
          AND r.pickup_datetime >= TIMESTAMP '2025-03-01' AND r.pickup_datetime < TIMESTAMP '2025-04-01'
    """).fetchall()[0][0]
    _rows.append({"wariant": "DuckDB, surowe pliki (3 miesiące, join stref)", "czas_s": time.perf_counter() - _t0, "wynik": _v1})

    _t0 = time.perf_counter()
    _v2 = (
        pl.scan_parquet((PROC / "hvfhv" / "**" / "*.parquet").as_posix(), hive_partitioning=True)
        .filter(pl.col("month") == "2025-03", pl.col("firma") == "Uber", pl.col("pu_borough") == "Manhattan")
        .select(pl.col("take_rate").median())
        .collect(engine="streaming")
        .item()
    )
    _rows.append({"wariant": "Polars lazy, dane robocze (partycja 2025-03)", "czas_s": time.perf_counter() - _t0, "wynik": _v2})

    _t0 = time.perf_counter()
    _df = pl.read_parquet(RAW / f"fhvhv_tripdata_{MONTHS[-1]}.parquet")
    _eager_mb = _df.estimated_size("mb")
    del _df
    _rows.append({"wariant": f"Polars eager read_parquet 1 surowego miesiąca ({_eager_mb:,.0f} MB w RAM)", "czas_s": time.perf_counter() - _t0, "wynik": None})

    bench_df = pl.DataFrame(_rows).with_columns(pl.col("czas_s").round(2))

    _raw_mb = sum(p.stat().st_size for p in RAW.glob("fhvhv_tripdata_*.parquet")) / 1024**2
    _proc_mb = sum(p.stat().st_size for p in (PROC / "hvfhv").rglob("*.parquet")) / 1024**2
    mo.vstack([
        bench_df,
        mo.md(f"Rozmiar HVFHV na dysku: surowe **{_raw_mb:,.0f} MB** → robocze **{_proc_mb:,.0f} MB** "
              f"(×{_raw_mb / _proc_mb:.1f} mniej). Wczytanie **jednego** miesiąca *eager* zajmuje **{_eager_mb:,.0f} MB** RAM — "
              f"trzy miesiące to ok. {3 * _eager_mb / 1024:.1f} GB, dlatego analiza używa trybu leniwego/strumieniowego."),
    ])
    return (bench_df,)


@app.cell
def _(bench_df, mo):
    _t_raw, _t_proc = bench_df["czas_s"][0], bench_df["czas_s"][1]
    mo.callout(
        mo.md(f"**Decyzja:** zapytanie na danych roboczych trwało **{_t_proc:.2f} s** wobec **{_t_raw:.2f} s** na surowych "
              f"(×{_t_raw / max(_t_proc, 1e-9):.1f}). Wyniki są zgodne ({bench_df['wynik'][0]:.4f} vs {bench_df['wynik'][1]:.4f}), "
              "więc dalsza analiza pracuje na `data/processed/` przez Polars lazy, a DuckDB służy do weryfikacji."),
        kind="info",
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    **Dalej:** `03_analiza.py`.
    """)
    return


if __name__ == "__main__":
    app.run()
