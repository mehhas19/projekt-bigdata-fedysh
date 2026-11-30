import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium", app_title="03 – Analiza")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # 03 — Analiza: kto zarabia na kursie?

    **Pytanie badawcze:** jaką część opłaty pasażera zatrzymuje platforma (Uber/Lyft), ile dostaje kierowca,
    jak długo czeka pasażer — i jak to wygląda na tle żółtej taksówki? Czy pogoda zmienia obraz?

    Dane robocze z `02_jakosc.py` (Parquet, partycje po miesiącach). Narzędzie główne: **Polars lazy + `engine="streaming"`**
    (60 mln wierszy nie trafia do pamięci naraz), wyniki **weryfikujemy niezależnie w DuckDB**.

    Definicje (ważne — ich zmiana zmienia wnioski):

    - **udział platformy** = `(base_passenger_fare − driver_pay) / base_passenger_fare` — liczony jako **suma/suma** (ważony wartością kursów),
      a obok mediana per kurs;
    - **oczekiwanie** = `pickup − request` (bez rezerwacji > 2 h);
    - **wypłata na godzinę kursu** = `driver_pay / (trip_time/3600)` — to *nie* jest stawka godzinowa kierowcy (nie liczy czasu bez pasażera).
    """)
    return


@app.cell
def _():
    import marimo as mo
    import altair as alt
    import duckdb
    import polars as pl

    alt.data_transformers.disable_max_rows()
    return alt, duckdb, mo, pl


@app.cell
def _(mo, pl):
    ROOT = mo.notebook_dir().parent
    PROC = ROOT / "data" / "processed"
    RAW = ROOT / "data" / "raw"
    mo.stop(
        not (PROC / "hvfhv").exists(),
        mo.callout(mo.md("Brak `data/processed/` — uruchom najpierw `02_jakosc.py`."), kind="danger"),
    )
    hv = pl.scan_parquet((PROC / "hvfhv" / "**" / "*.parquet").as_posix(), hive_partitioning=True)
    ye = pl.scan_parquet((PROC / "yellow" / "**" / "*.parquet").as_posix(), hive_partitioning=True)
    weather = pl.read_parquet(RAW / "weather_nyc.parquet")
    DOW = ["pn", "wt", "śr", "cz", "pt", "sb", "nd"]
    BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
    return BOROUGHS, PROC, hv, weather, ye


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Jedna agregacja, wiele pytań

    Zamiast liczyć każde pytanie od zera na 60 mln wierszy, robimy **jedno przejście** i budujemy małą
    kostkę (miesiąc × firma × dzielnica × dzień tygodnia × godzina) z **sumami i licznościami** — z nich wyznaczamy
    wszystkie wskaźniki ważone. Kostkę zapisujemy też do `data/processed/agg_*.parquet`; na niej działa aplikacja `04_aplikacja.py`.
    """)
    return


@app.cell
def _(PROC, hv, mo, pl, time_it):
    _out = PROC / "agg_hv.parquet"
    with mo.status.spinner(title="Agregacja HVFHV (60 mln wierszy)…"):
        cube_hv, _sec = time_it(
            lambda: (
                hv.with_columns(
                    pl.col("pickup_datetime").dt.hour().alias("hour"),
                    (pl.col("pickup_datetime").dt.weekday() - 1).alias("dow"),
                    pl.col("pu_borough").fill_null("Nieznana"),
                    (~pl.col("flag_dlugie_oczekiwanie")).cast(pl.Int8).alias("wait_ok"),
                )
                .group_by("month", "firma", "pu_borough", "dow", "hour")
                .agg(
                    pl.len().alias("n"),
                    pl.col("base_passenger_fare").sum().alias("fare_sum"),
                    pl.col("driver_pay").sum().alias("pay_sum"),
                    pl.col("tips").sum().alias("tips_sum"),
                    pl.col("trip_miles").cast(pl.Float64).sum().alias("miles_sum"),
                    pl.col("trip_time_s").cast(pl.Float64).sum().alias("time_sum"),
                    (pl.col("wait_s").cast(pl.Float64) * pl.col("wait_ok")).sum().alias("wait_sum"),
                    pl.col("wait_ok").sum().alias("wait_n"),
                    pl.col("flag_wyplata_gt_oplata").sum().alias("n_pay_gt_fare"),
                )
                .collect(engine="streaming")
            )
        )
    cube_hv.write_parquet(_out)
    mo.md(f"Kostka HVFHV: **{cube_hv.height:,}** wierszy (z {int(cube_hv['n'].sum()):,} kursów), policzona w **{_sec:.1f} s**.")
    return (cube_hv,)


@app.cell
def _():
    import time

    def time_it(fn):
        t0 = time.perf_counter()
        r = fn()
        return r, time.perf_counter() - t0

    return (time_it,)


@app.cell
def _(PROC, mo, pl, time_it, ye):
    with mo.status.spinner(title="Agregacja żółtych taksówek…"):
        cube_ye, _sec = time_it(
            lambda: (
                ye.with_columns(
                    pl.col("pickup_datetime").dt.hour().alias("hour"),
                    (pl.col("pickup_datetime").dt.weekday() - 1).alias("dow"),
                    pl.col("pu_borough").fill_null("Nieznana"),
                    (pl.col("payment_type") == 1).cast(pl.Int8).alias("card"),
                )
                .group_by("month", "pu_borough", "dow", "hour")
                .agg(
                    pl.len().alias("n"),
                    pl.col("fare_amount").sum().alias("fare_sum"),
                    pl.col("trip_miles").cast(pl.Float64).sum().alias("miles_sum"),
                    (pl.col("tip_amount") * pl.col("card")).sum().alias("tips_card_sum"),
                    (pl.col("fare_amount") * pl.col("card")).sum().alias("fare_card_sum"),
                    pl.col("card").sum().alias("n_card"),
                )
                .collect(engine="streaming")
            )
        )
    cube_ye.write_parquet(PROC / "agg_ye.parquet")
    mo.md(f"Kostka Yellow: **{cube_ye.height:,}** wierszy (z {int(cube_ye['n'].sum()):,} kursów), **{_sec:.1f} s**.")
    return (cube_ye,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Udział platformy: Uber vs Lyft
    """)
    return


@app.cell
def _(cube_hv, pl):
    by_firm = (
        cube_hv.group_by("firma")
        .agg(pl.col("n").sum(), pl.col("fare_sum").sum(), pl.col("pay_sum").sum(), pl.col("miles_sum").sum(),
             pl.col("time_sum").sum(), pl.col("tips_sum").sum(), pl.col("wait_sum").sum(), pl.col("wait_n").sum())
        .with_columns(
            ((pl.col("fare_sum") - pl.col("pay_sum")) / pl.col("fare_sum")).alias("udzial_platformy"),
            (pl.col("fare_sum") / pl.col("n")).alias("srednia_oplata"),
            (pl.col("pay_sum") / pl.col("n")).alias("srednia_wyplata"),
            (pl.col("fare_sum") / pl.col("miles_sum")).alias("oplata_za_mile"),
            (pl.col("pay_sum") / (pl.col("time_sum") / 3600)).alias("wyplata_na_h_kursu"),
            (pl.col("wait_sum") / pl.col("wait_n") / 60).alias("sr_oczekiwanie_min"),
        )
        .sort("n", descending=True)
    )
    by_firm.select("firma", "n", "udzial_platformy", "srednia_oplata", "srednia_wyplata", "oplata_za_mile",
                   "wyplata_na_h_kursu", "sr_oczekiwanie_min")
    return (by_firm,)


@app.cell
def _(hv, mo, pl, time_it):
    # mediany i percentyle per kurs — nie da się ich złożyć z sum, więc osobne przejście
    with mo.status.spinner(title="Mediana i p95 udziału platformy…"):
        quant, _sec = time_it(
            lambda: hv.group_by("firma")
            .agg(
                pl.col("take_rate").median().alias("mediana"),
                pl.col("take_rate").quantile(0.05).alias("p05"),
                pl.col("take_rate").quantile(0.95).alias("p95"),
                (pl.col("take_rate") < 0).mean().alias("ujemny_udzial"),
                pl.col("wait_s").filter(~pl.col("flag_dlugie_oczekiwanie")).median().alias("mediana_oczek_s"),
                pl.col("wait_s").filter(~pl.col("flag_dlugie_oczekiwanie")).quantile(0.9).alias("p90_oczek_s"),
            )
            .collect(engine="streaming")
        )
    mo.vstack([mo.md(f"Czas: {_sec:.1f} s"), quant.sort("firma", descending=True)])
    return (quant,)


@app.cell
def _(alt, cube_hv, pl):
    by_hour = (
        cube_hv.group_by("firma", "hour")
        .agg(pl.col("fare_sum").sum(), pl.col("pay_sum").sum(), pl.col("n").sum())
        .with_columns(((pl.col("fare_sum") - pl.col("pay_sum")) / pl.col("fare_sum") * 100).alias("udzial_proc"))
        .sort("firma", "hour")
    )
    chart_hour = (
        alt.Chart(by_hour)
        .mark_line(point=True)
        .encode(
            x=alt.X("hour:O", title="godzina rozpoczęcia kursu"),
            y=alt.Y("udzial_proc:Q", title="udział platformy w opłacie pasażera [%]", scale=alt.Scale(zero=False)),
            color=alt.Color("firma:N", title="firma", scale=alt.Scale(domain=["Uber", "Lyft"], range=["#1f2937", "#e11d8f"])),
            tooltip=["firma", "hour", alt.Tooltip("udzial_proc:Q", format=".1f"), alt.Tooltip("n:Q", format=",")],
        )
        .properties(title="Wykres 1. Udział platformy w opłacie pasażera wg godziny (sum/sum, 3 mies. 2025)", width=640, height=320)
    )
    chart_hour
    return


@app.cell
def _(BOROUGHS, alt, cube_hv, pl):
    by_borough = (
        cube_hv.filter(pl.col("pu_borough").is_in(BOROUGHS))
        .group_by("firma", "pu_borough")
        .agg(pl.col("fare_sum").sum(), pl.col("pay_sum").sum(), pl.col("n").sum(), pl.col("wait_sum").sum(), pl.col("wait_n").sum())
        .with_columns(
            ((pl.col("fare_sum") - pl.col("pay_sum")) / pl.col("fare_sum") * 100).alias("udzial_proc"),
            (pl.col("wait_sum") / pl.col("wait_n") / 60).alias("oczekiwanie_min"),
        )
    )
    chart_borough = (
        alt.Chart(by_borough)
        .mark_bar()
        .encode(
            x=alt.X("pu_borough:N", sort=BOROUGHS, title="dzielnica startu kursu"),
            xOffset="firma:N",
            y=alt.Y("oczekiwanie_min:Q", title="średni czas oczekiwania [min]"),
            color=alt.Color("firma:N", scale=alt.Scale(domain=["Uber", "Lyft"], range=["#1f2937", "#e11d8f"])),
            tooltip=["firma", "pu_borough", alt.Tooltip("oczekiwanie_min:Q", format=".2f"),
                     alt.Tooltip("udzial_proc:Q", format=".1f"), alt.Tooltip("n:Q", format=",")],
        )
        .properties(title="Wykres 2. Czas oczekiwania na podjazd wg dzielnicy (bez rezerwacji > 2 h)", width=640, height=320)
    )
    chart_borough
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Pogoda: `join_asof` kursów z godzinową prognozą/reanalizą

    Kursy agregujemy do **godziny** (≈ 2 160 godzin × firma), a potem łączymy z pogodą **`join_asof`** (strategia `backward`:
    do godziny przypisujemy ostatni dostępny odczyt pogody nie późniejszy niż początek godziny; tolerancja 1 h —
    luka w pogodzie nie zostanie po cichu „zapełniona” starym odczytem). Oba źródła są w czasie lokalnym NYC.
    """)
    return


@app.cell
def _(hv, mo, pl, time_it, weather):
    with mo.status.spinner(title="Agregacja godzinowa + join_asof…"):
        hourly, _sec = time_it(
            lambda: hv.with_columns(
                pl.col("pickup_datetime").dt.truncate("1h").alias("time"),
                (~pl.col("flag_dlugie_oczekiwanie")).cast(pl.Int8).alias("wait_ok"),
            )
            .group_by("time", "firma")
            .agg(
                pl.len().alias("n"),
                pl.col("base_passenger_fare").sum().alias("fare_sum"),
                pl.col("driver_pay").sum().alias("pay_sum"),
                pl.col("trip_miles").cast(pl.Float64).sum().alias("miles_sum"),
                (pl.col("wait_s").cast(pl.Float64) * pl.col("wait_ok")).sum().alias("wait_sum"),
                pl.col("wait_ok").sum().alias("wait_n"),
            )
            .sort("time")
            .collect(engine="streaming")
        )
        hourly_w = hourly.sort("time").join_asof(
            weather.sort("time"), on="time", strategy="backward", tolerance="1h"
        ).with_columns(
            pl.when(pl.col("precipitation") > 0.1).then(pl.lit("opady (> 0,1 mm/h)")).otherwise(pl.lit("sucho")).alias("pogoda"),
        )
    n_unmatched = hourly_w.filter(pl.col("temperature_2m").is_null()).height
    mo.md(f"Godzin × firma: **{hourly_w.height:,}**; bez dopasowanej pogody: **{n_unmatched}**; czas: {_sec:.1f} s.")
    return (hourly_w,)


@app.cell
def _(hourly_w, pl):
    weather_cmp = (
        hourly_w.filter(pl.col("temperature_2m").is_not_null())
        .group_by("firma", "pogoda")
        .agg(
            pl.col("n").sum().alias("kursy"),
            pl.len().alias("godzin"),
            pl.col("fare_sum").sum(), pl.col("pay_sum").sum(), pl.col("miles_sum").sum(),
            pl.col("wait_sum").sum(), pl.col("wait_n").sum(),
        )
        .with_columns(
            ((pl.col("fare_sum") - pl.col("pay_sum")) / pl.col("fare_sum") * 100).alias("udzial_proc"),
            (pl.col("fare_sum") / pl.col("miles_sum")).alias("oplata_za_mile"),
            (pl.col("wait_sum") / pl.col("wait_n") / 60).alias("oczekiwanie_min"),
            (pl.col("kursy") / pl.col("godzin")).alias("kursow_na_godz"),
        )
        .sort("firma", "pogoda")
    )
    weather_cmp.select("firma", "pogoda", "godzin", "kursow_na_godz", "udzial_proc", "oplata_za_mile", "oczekiwanie_min")
    return (weather_cmp,)


@app.cell
def _(alt, hourly_w, pl):
    _d = (
        hourly_w.filter(pl.col("temperature_2m").is_not_null(), pl.col("firma") == "Uber")
        .with_columns(
            pl.col("time").dt.hour().alias("hour"),
            (pl.col("wait_sum") / pl.col("wait_n") / 60).alias("oczekiwanie_min"),
            ((pl.col("fare_sum") - pl.col("pay_sum")) / pl.col("fare_sum") * 100).alias("udzial_proc"),
        )
        .group_by("hour", "pogoda")
        .agg(pl.col("oczekiwanie_min").mean(), pl.col("udzial_proc").mean(), pl.len().alias("godzin"))
    )
    chart_weather = (
        alt.Chart(_d)
        .mark_line(point=True)
        .encode(
            x=alt.X("hour:O", title="godzina doby"),
            y=alt.Y("oczekiwanie_min:Q", title="średnie oczekiwanie Ubera [min]", scale=alt.Scale(zero=False)),
            color=alt.Color("pogoda:N", title=None, scale=alt.Scale(range=["#2563eb", "#f59e0b"])),
            tooltip=["hour", "pogoda", alt.Tooltip("oczekiwanie_min:Q", format=".2f"), "godzin"],
        )
        .properties(title="Wykres 3. Uber: oczekiwanie przy opadach i bez, wg godziny doby", width=640, height=320)
    )
    chart_weather
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Uber kontra żółta taksówka

    Porównujemy to, co da się porównać uczciwie:

    - **opłata za milę**: `base_passenger_fare` (Uber, bez podatków i opłat) vs `fare_amount` (taksometr żółtej taksówki, także bez dopłat) — obie wartości to „czysta cena przejazdu”;
    - **napiwki** żółtej taksówki tylko dla płatności kartą (gotówkowe nie są rejestrowane);
    - żółta taksówka **nie ma w danych wypłaty kierowcy** — nie policzymy jej „udziału platformy”, to ograniczenie, a nie wynik.
    """)
    return


@app.cell
def _(BOROUGHS, cube_hv, cube_ye, pl):
    _u = (
        cube_hv.filter(pl.col("firma") == "Uber", pl.col("pu_borough").is_in(BOROUGHS))
        .group_by("pu_borough")
        .agg(pl.col("n").sum().alias("n_uber"), pl.col("fare_sum").sum().alias("fare_u"), pl.col("miles_sum").sum().alias("miles_u"),
             pl.col("pay_sum").sum().alias("pay_u"), pl.col("tips_sum").sum().alias("tips_u"))
    )
    _y = (
        cube_ye.filter(pl.col("pu_borough").is_in(BOROUGHS))
        .group_by("pu_borough")
        .agg(pl.col("n").sum().alias("n_yellow"), pl.col("fare_sum").sum().alias("fare_y"), pl.col("miles_sum").sum().alias("miles_y"),
             pl.col("tips_card_sum").sum().alias("tips_y"), pl.col("fare_card_sum").sum().alias("fare_card_y"))
    )
    compare = (
        _u.join(_y, on="pu_borough", how="inner")
        .with_columns(
            (pl.col("fare_u") / pl.col("n_uber")).alias("Uber_oplata"),
            (pl.col("fare_y") / pl.col("n_yellow")).alias("Yellow_oplata"),
            (pl.col("fare_u") / pl.col("miles_u")).alias("Uber_za_mile"),
            (pl.col("fare_y") / pl.col("miles_y")).alias("Yellow_za_mile"),
            (pl.col("miles_u") / pl.col("n_uber")).alias("Uber_mile"),
            (pl.col("miles_y") / pl.col("n_yellow")).alias("Yellow_mile"),
            (pl.col("n_uber") / pl.col("n_yellow")).alias("uber_na_1_yellow"),
            (100 * pl.col("tips_u") / pl.col("fare_u")).alias("Uber_napiwek_proc"),
            (100 * pl.col("tips_y") / pl.col("fare_card_y")).alias("Yellow_napiwek_karta_proc"),
        )
        .sort("n_uber", descending=True)
    )
    compare.select("pu_borough", "n_uber", "n_yellow", "uber_na_1_yellow", "Uber_oplata", "Yellow_oplata",
                   "Uber_za_mile", "Yellow_za_mile", "Uber_mile", "Yellow_mile", "Uber_napiwek_proc", "Yellow_napiwek_karta_proc")
    return (compare,)


@app.cell
def _(alt, cube_hv, cube_ye, pl):
    _hu = (cube_hv.filter(pl.col("firma") == "Uber").group_by("hour").agg(pl.col("n").sum(), pl.col("fare_sum").sum(), pl.col("pay_sum").sum())
           .with_columns(pl.lit("Uber").alias("typ"), (pl.col("n") / 90).alias("kursow_dziennie")))
    _hy = (cube_ye.group_by("hour").agg(pl.col("n").sum(), pl.col("fare_sum").sum())
           .with_columns(pl.lit("Żółta taksówka").alias("typ"), (pl.col("n") / 90).alias("kursow_dziennie")))
    _hl = (cube_hv.filter(pl.col("firma") == "Lyft").group_by("hour").agg(pl.col("n").sum())
           .with_columns(pl.lit("Lyft").alias("typ"), (pl.col("n") / 90).alias("kursow_dziennie")))
    volume = pl.concat([_hu.select("hour", "typ", "kursow_dziennie"), _hy.select("hour", "typ", "kursow_dziennie"),
                        _hl.select("hour", "typ", "kursow_dziennie")])
    chart_volume = (
        alt.Chart(volume)
        .mark_area(opacity=0.55, line=True)
        .encode(
            x=alt.X("hour:O", title="godzina doby"),
            y=alt.Y("kursow_dziennie:Q", title="średnio kursów na dobę w tej godzinie"),
            color=alt.Color("typ:N", title=None, scale=alt.Scale(domain=["Uber", "Lyft", "Żółta taksówka"], range=["#1f2937", "#e11d8f", "#f2b705"])),
            tooltip=["typ", "hour", alt.Tooltip("kursow_dziennie:Q", format=",.0f")],
        )
        .properties(title="Wykres 4. Skala rynku: Uber, Lyft i żółta taksówka wg godziny (śr. na dobę, I–III 2025)", width=640, height=320)
    )
    chart_volume
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. Weryfikacja wyników niezależnym narzędziem

    Te same wskaźniki liczymy w **DuckDB** bezpośrednio na plikach Parquet (SQL, inny silnik, inna ścieżka kodu)
    i porównujemy z wynikami z Polars. Różnica musi być pomijalna (`assert`).
    """)
    return


@app.cell
def _(PROC, by_firm, duckdb, mo, quant):
    _con = duckdb.connect()
    _glob = (PROC / "hvfhv" / "**" / "*.parquet").as_posix()
    _chk = _con.sql(f"""
        SELECT firma, count(*) AS n,
               1 - sum(driver_pay) / sum(base_passenger_fare) AS udzial,
               median(take_rate) AS mediana
        FROM read_parquet('{_glob}', hive_partitioning = true) GROUP BY firma ORDER BY firma
    """).pl()
    _ye_n = _con.sql(f"SELECT count(*) FROM read_parquet('{(PROC / 'yellow' / '**' / '*.parquet').as_posix()}', hive_partitioning = true)").fetchall()[0][0]
    for _r in _chk.iter_rows(named=True):
        _p = by_firm.filter(by_firm["firma"] == _r["firma"]).row(0, named=True)
        _q = quant.filter(quant["firma"] == _r["firma"]).row(0, named=True)
        assert _p["n"] == _r["n"], (_r["firma"], _p["n"], _r["n"])
        assert abs(_p["udzial_platformy"] - _r["udzial"]) < 1e-9, (_r["firma"], _p["udzial_platformy"], _r["udzial"])
        assert abs(_q["mediana"] - _r["mediana"]) < 1e-6, (_r["firma"], _q["mediana"], _r["mediana"])
    mo.vstack([
        _chk,
        mo.callout(mo.md(f"✅ Polars i DuckDB zgodne dla liczby kursów, udziału platformy i mediany (Uber, Lyft). Yellow: {_ye_n:,} kursów."), kind="success"),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Wnioski
    """)
    return


@app.cell(expand_output=True)
def _(by_firm, compare, mo, pl, quant, weather_cmp):
    _f = {r["firma"]: r for r in by_firm.iter_rows(named=True)}
    _q = {r["firma"]: r for r in quant.iter_rows(named=True)}
    _w = {(r["firma"], r["pogoda"]): r for r in weather_cmp.iter_rows(named=True)}
    _man = compare.filter(pl.col("pu_borough") == "Manhattan").row(0, named=True)
    _rain = _w.get(("Uber", "opady (> 0,1 mm/h)"))
    _dry = _w.get(("Uber", "sucho"))
    _share_uber = _f["Uber"]["n"] / (_f["Uber"]["n"] + _f["Lyft"]["n"]) * 100
    _w_line = (
        f"W godzinach z opadami Uber miał oczekiwanie **{_rain['oczekiwanie_min']:.2f} min** wobec **{_dry['oczekiwanie_min']:.2f} min** bez opadów "
        f"i udział platformy **{_rain['udzial_proc']:.1f}% vs {_dry['udzial_proc']:.1f}%** "
        f"(**{_rain['kursow_na_godz']:,.0f} vs {_dry['kursow_na_godz']:,.0f}** kursów na godzinę)."
        if _rain and _dry else "Brak godzin z opadami w analizowanym okresie."
    )
    _hi_firm = "Uber" if _f["Uber"]["udzial_platformy"] >= _f["Lyft"]["udzial_platformy"] else "Lyft"
    _lo_firm = "Lyft" if _hi_firm == "Uber" else "Uber"
    _gap_pp = 100 * abs(_f["Uber"]["udzial_platformy"] - _f["Lyft"]["udzial_platformy"])
    _cheap = "Uber" if _man["Uber_za_mile"] < _man["Yellow_za_mile"] else "żółta taksówka"
    _dear = "żółta taksówka" if _cheap == "Uber" else "Uber"
    _gap_mile = abs(_man["Uber_za_mile"] - _man["Yellow_za_mile"])
    _tip_hi = "Uber" if _man["Uber_napiwek_proc"] >= _man["Yellow_napiwek_karta_proc"] else "żółta taksówka"
    mo.md(f"""
    1. **Platforma zatrzymuje {100 * _f['Uber']['udzial_platformy']:.1f}% opłaty pasażera przy Uberze i {100 * _f['Lyft']['udzial_platformy']:.1f}% przy Lyfcie**
       (sumarycznie; mediana per kurs: {100 * _q['Uber']['mediana']:.1f}% i {100 * _q['Lyft']['mediana']:.1f}%, 90% kursów Ubera mieści się w przedziale
       {100 * _q['Uber']['p05']:.0f}–{100 * _q['Uber']['p95']:.0f}%). Uber obsługuje {_share_uber:.0f}% kursów HVFHV, więc przy tej skali różnica udziału
       platformy między firmami przekłada się na miliony dolarów.
       **Rekomendacja (regulator / TLC):** monitorować udział platformy jako wskaźnik i raportować go osobno dla każdej firmy; firma {_hi_firm} zatrzymuje o {_gap_pp:.1f} p.p. więcej niż {_lo_firm} — to punkt odniesienia przy rozmowach o minimalnej wypłacie kierowców.
    2. **Średnio przy Uberze kierowca dostaje {_f['Uber']['srednia_wyplata']:.2f} $ z opłaty {_f['Uber']['srednia_oplata']:.2f} $**
       (wypłata {_f['Uber']['wyplata_na_h_kursu']:.0f} $ za godzinę *kursu* — bez czasu dojazdu i oczekiwania na zlecenie, więc to nie jest stawka godzinowa).
       Udział platformy zmienia się w ciągu doby (Wykres 1) — nie jest stałą prowizją, lecz wynikiem algorytmu wyceny po stronie pasażera i wypłaty po stronie kierowcy.
       **Rekomendacja (kierowca):** nie oceniać zlecenia po stałej „prowizji” — porównywać wypłatę za godzinę kursu i za milę w danej godzinie (Wykres 1); w godzinach o niższym udziale platformy ta sama opłata pasażera zostawia więcej kierowcy.
    3. **Uber vs żółta taksówka na Manhattanie:** opłata za milę **{_man['Uber_za_mile']:.2f} $ (Uber) vs {_man['Yellow_za_mile']:.2f} $ (Yellow)**, średni kurs
       **{_man['Uber_mile']:.1f} vs {_man['Yellow_mile']:.1f} mili**; na jedną żółtą taksówkę przypada **{_man['uber_na_1_yellow']:.1f}** kursów Ubera.
       Napiwek: {_man['Uber_napiwek_proc']:.1f}% (Uber) vs {_man['Yellow_napiwek_karta_proc']:.1f}% (Yellow, tylko karta).
       **Rekomendacja (pasażer):** na Manhattanie taniej za milę wychodzi {_cheap} (różnica {_gap_mile:.2f} $/milę względem: {_dear}); przy krótkich kursach warto porównać obie opcje, bo opłata za kurs zależy też od długości trasy. Napiwków nie porównujemy wprost: w Yellow liczymy tylko płatności kartą, a w HVFHV `tips` to napiwki z aplikacji odniesione do wszystkich kursów.
    4. **Pasażer czeka** średnio {_f['Uber']['sr_oczekiwanie_min']:.1f} min (Uber) i {_f['Lyft']['sr_oczekiwanie_min']:.1f} min (Lyft);
       mediana {_q['Uber']['mediana_oczek_s'] / 60:.1f} min, p90 {_q['Uber']['p90_oczek_s'] / 60:.1f} min (Uber). Różnice między dzielnicami widać na Wykresie 2.
       **Rekomendacja (operator):** w dzielnicach i godzinach z najdłuższym oczekiwaniem (Wykres 2) potrzebna większa podaż kierowców — tam najłatwiej skrócić czas oczekiwania, a mediana i p90 są lepszym celem niż średnia.
    5. **Pogoda:** {_w_line} Pogoda jest tylko jedną z przyczyn: o oczekiwaniu decyduje też godzina i dzielnica.
       **Rekomendacja (planowanie podaży):** traktować prognozę opadów jako sygnał do wcześniejszej zachęty kierowców (premie na godziny z opadami), ale nie jako jedyny czynnik — efekt pogody trzeba testować osobno dla godzin szczytu i dla dzielnic.

    **Ograniczenia (czego te dane nie mówią):**

    - `driver_pay` to wypłata z aplikacji — **nie zawiera kosztów kierowcy** (paliwo, wynajem/rata, ubezpieczenie), więc „zarobek netto” kierowcy jest nieznany;
    - w danych żółtej taksówki **nie ma wypłaty kierowcy ani prowizji**, więc udziału platformy nie da się porównać wprost; porównujemy **ceny dla pasażera**;
    - `base_passenger_fare` Ubera nie zawiera opłat i podatków (m.in. `cbd_congestion_fee` od stycznia 2025), a `fare_amount` taksometru ma inne dopłaty — porównanie jest przybliżone;
    - 3 miesiące zimy (I–III 2025) — wnioski o pogodzie i popycie **nie przenoszą się na lato**;
    - pogoda z jednego punktu (centrum Manhattanu) i z reanalizy ERA5, nie z lokalnych stacji; „opady” = > 0,1 mm/h;
    - zależności są **korelacjami**: opady współwystępują z porą dnia i dniem tygodnia, nie izolujemy ich wpływu;
    - przy Uberze dzielnica = dzielnica **startu** kursu, a część kursów (EWR, strefy nieznane) pominięto w zestawieniu dzielnic.
    """)
    return


if __name__ == "__main__":
    app.run()
