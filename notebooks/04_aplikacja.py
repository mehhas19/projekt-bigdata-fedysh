import marimo

__generated_with = "0.25.1"
app = marimo.App(width="full", app_title="Uber vs żółta taksówka — NYC")


@app.cell
def _():
    import marimo as mo
    import altair as alt
    import polars as pl

    return alt, mo, pl


@app.cell
def _(mo, pl):
    PROC = mo.notebook_dir().parent / "data" / "processed"
    mo.stop(
        not (PROC / "agg_hv.parquet").exists(),
        mo.callout(mo.md("Brak `data/processed/agg_*.parquet` — uruchom najpierw `03_analiza.py`."), kind="danger"),
    )
    hv = pl.read_parquet(PROC / "agg_hv.parquet")
    ye = pl.read_parquet(PROC / "agg_ye.parquet")
    DOW = ["pn", "wt", "śr", "cz", "pt", "sb", "nd"]
    BOROUGHS = sorted(set(hv["pu_borough"].unique()) & {"Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"})
    MONTHS = sorted(hv["month"].unique().to_list())
    return BOROUGHS, DOW, MONTHS, hv, ye


@app.cell
def _(BOROUGHS, MONTHS, mo):
    firma = mo.ui.multiselect(["Uber", "Lyft"], value=["Uber", "Lyft"], label="Firma")
    borough = mo.ui.multiselect(BOROUGHS, value=BOROUGHS, label="Dzielnica startu")
    months = mo.ui.multiselect(MONTHS, value=MONTHS, label="Miesiąc")
    hours = mo.ui.range_slider(0, 23, value=(0, 23), step=1, label="Godziny", show_value=True)
    weekend = mo.ui.dropdown({"cały tydzień": "all", "dni robocze": "wd", "weekend": "we"}, value="cały tydzień", label="Dni")
    return borough, firma, hours, months, weekend


@app.cell
def _(borough, firma, hours, mo, months, weekend):
    mo.vstack([
        mo.md("# Uber kontra żółta taksówka — kto zarabia na kursie w Nowym Jorku?\n"
              "_NYC TLC, styczeń–marzec 2025. Wskaźniki liczone z agregatów ważonych (sumy/sumy), nie ze średnich ze średnich._"),
        mo.hstack([firma, months, weekend, hours], justify="start", gap=2),
        borough,
    ])
    return


@app.cell
def _(borough, firma, hours, hv, months, pl, weekend, ye):
    def _flt(df, has_firm):
        _d = df.filter(
            pl.col("pu_borough").is_in(borough.value),
            pl.col("month").is_in(months.value),
            pl.col("hour").is_between(hours.value[0], hours.value[1]),
        )
        if weekend.value == "wd":
            _d = _d.filter(pl.col("dow") < 5)
        elif weekend.value == "we":
            _d = _d.filter(pl.col("dow") >= 5)
        if has_firm:
            _d = _d.filter(pl.col("firma").is_in(firma.value))
        return _d

    f_hv = _flt(hv, True)
    f_ye = _flt(ye, False)
    return f_hv, f_ye


@app.cell
def _(f_hv, f_ye, mo, pl):
    mo.stop(f_hv.height == 0, mo.callout(mo.md("Brak danych dla wybranych filtrów."), kind="warn"))
    _s = f_hv.select(pl.col("n").sum(), pl.col("fare_sum").sum(), pl.col("pay_sum").sum(), pl.col("miles_sum").sum(),
                     pl.col("wait_sum").sum(), pl.col("wait_n").sum()).row(0, named=True)
    _y = f_ye.select(pl.col("n").sum(), pl.col("fare_sum").sum(), pl.col("miles_sum").sum()).row(0, named=True)
    _take = 100 * (_s["fare_sum"] - _s["pay_sum"]) / _s["fare_sum"]
    _wait = _s["wait_sum"] / max(_s["wait_n"], 1) / 60
    _upm = _s["fare_sum"] / _s["miles_sum"]
    _ypm = _y["fare_sum"] / _y["miles_sum"] if _y["miles_sum"] else float("nan")
    mo.hstack(
        [
            mo.stat(f"{_s['n']:,.0f}", label="kursy HVFHV (wybrane firmy)", caption=f"Yellow: {_y['n'] or 0:,.0f}"),
            mo.stat(f"{_take:.1f}%", label="udział platformy w opłacie"),
            mo.stat(f"{_s['pay_sum'] / _s['n']:.2f} $", label="średnia wypłata kierowcy", caption=f"opłata: {_s['fare_sum'] / _s['n']:.2f} $"),
            mo.stat(f"{_wait:.1f} min", label="średnie oczekiwanie"),
            mo.stat(f"{_upm:.2f} $ / {_ypm:.2f} $", label="opłata za milę: HVFHV / Yellow"),
        ],
        justify="space-around",
    )
    return


@app.cell
def _(DOW, alt, f_hv, mo, pl):
    mo.stop(f_hv.height == 0)
    _h = (
        f_hv.group_by("firma", "hour").agg(pl.col("fare_sum").sum(), pl.col("pay_sum").sum(), pl.col("n").sum())
        .with_columns(((pl.col("fare_sum") - pl.col("pay_sum")) / pl.col("fare_sum") * 100).alias("udzial"))
    )
    _c1 = (
        alt.Chart(_h).mark_line(point=True)
        .encode(x=alt.X("hour:O", title="godzina"), y=alt.Y("udzial:Q", title="udział platformy [%]", scale=alt.Scale(zero=False)),
                color=alt.Color("firma:N", scale=alt.Scale(domain=["Uber", "Lyft"], range=["#1f2937", "#e11d8f"])),
                tooltip=["firma", "hour", alt.Tooltip("udzial:Q", format=".1f"), alt.Tooltip("n:Q", format=",")])
        .properties(title="Udział platformy wg godziny", width=520, height=300)
    )
    _d = (
        f_hv.group_by("firma", "dow").agg(pl.col("n").sum()).with_columns(pl.col("dow").replace_strict(dict(enumerate(DOW)), return_dtype=pl.Utf8).alias("dzien"))
    )
    _c2 = (
        alt.Chart(_d).mark_bar()
        .encode(x=alt.X("dzien:N", sort=DOW, title=None), y=alt.Y("n:Q", title="kursy"),
                color=alt.Color("firma:N", scale=alt.Scale(domain=["Uber", "Lyft"], range=["#1f2937", "#e11d8f"])),
                tooltip=["firma", "dzien", alt.Tooltip("n:Q", format=",")])
        .properties(title="Kursy wg dnia tygodnia", width=420, height=300)
    )
    mo.hstack([_c1, _c2], justify="start")
    return


@app.cell
def _(alt, f_hv, f_ye, mo, pl):
    mo.stop(f_hv.height == 0)
    _u = f_hv.group_by("pu_borough").agg(pl.col("fare_sum").sum().alias("f"), pl.col("miles_sum").sum().alias("m")).with_columns(
        (pl.col("f") / pl.col("m")).alias("za_mile"), pl.lit("HVFHV (wybrane)").alias("typ"))
    _y = f_ye.group_by("pu_borough").agg(pl.col("fare_sum").sum().alias("f"), pl.col("miles_sum").sum().alias("m")).with_columns(
        (pl.col("f") / pl.col("m")).alias("za_mile"), pl.lit("Żółta taksówka").alias("typ"))
    _c = (
        alt.Chart(pl.concat([_u, _y])).mark_bar()
        .encode(x=alt.X("pu_borough:N", title="dzielnica"), xOffset="typ:N", y=alt.Y("za_mile:Q", title="opłata za milę [$]"),
                color=alt.Color("typ:N", scale=alt.Scale(range=["#1f2937", "#f2b705"])),
                tooltip=["typ", "pu_borough", alt.Tooltip("za_mile:Q", format=".2f")])
        .properties(title="Opłata za milę: HVFHV vs żółta taksówka", width=960, height=300)
    )
    _c
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    _Źródło: NYC TLC Trip Record Data (HVFHV, Yellow), pogoda: Open-Meteo (CC BY 4.0). `driver_pay` nie zawiera kosztów kierowcy;
    dla żółtej taksówki brak danych o wypłacie kierowcy. Szczegóły i ograniczenia: notatnik `03_analiza.py` i README._
    """)
    return


if __name__ == "__main__":
    app.run()
