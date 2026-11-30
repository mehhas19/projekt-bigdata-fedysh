import marimo

__generated_with = "0.25.1"
app = marimo.App(width="medium", app_title="01 – Pozyskanie danych")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # 01 — Pozyskanie danych

    **Projekt:** Uber kontra żółta taksówka — kto zarabia na kursie w Nowym Jorku? (temat 13)
    **Autor:** Mykhailo Fedysh

    Notatnik **sam pobiera** wszystkie dane (nic nie ściągamy ręcznie) i jest **wznawialny**:
    pliki, które już są na dysku, są pomijane, a każdy plik zapisujemy najpierw jako `.part`
    i zmieniamy nazwę dopiero po pełnym pobraniu (przerwane pobieranie nie zostawi uszkodzonego pliku).

    | źródło | co | format | licencja |
    |---|---|---|---|
    | NYC TLC — High Volume FHV (Uber, Lyft) | każdy kurs: czasy, strefy, opłata pasażera, wypłata kierowcy | Parquet, 1 plik / miesiąc | dane publiczne miasta NYC (NYC Open Data Terms of Use) |
    | NYC TLC — Yellow Taxi | każdy kurs żółtej taksówki | Parquet, 1 plik / miesiąc | j.w. |
    | NYC TLC — Taxi Zone Lookup | strefa → dzielnica (borough) | CSV | j.w. |
    | Open-Meteo Historical Weather API (ERA5) | godzinowa pogoda w NYC | JSON → Parquet | CC BY 4.0 |

    Zakres: **styczeń–marzec 2025** (3 miesiące, ok. 60 mln kursów Ubera i Lyfta).
    Pobieranie ok. 1,5 GB trwa zwykle kilka minut; kolejne uruchomienia nic nie pobierają.
    """)
    return


@app.cell
def _():
    import marimo as mo
    import calendar
    import json
    import time
    import urllib.request
    import duckdb
    import polars as pl

    return calendar, duckdb, json, mo, pl, time, urllib


@app.cell
def _(calendar, mo):
    ROOT = mo.notebook_dir().parent
    RAW = ROOT / "data" / "raw"
    RAW.mkdir(parents=True, exist_ok=True)

    MONTHS = ["2025-01", "2025-02", "2025-03"]
    TLC = "https://d37ci6vzurychx.cloudfront.net"

    _y, _m = map(int, MONTHS[-1].split("-"))
    WEATHER_START = f"{MONTHS[0]}-01"
    WEATHER_END = f"{MONTHS[-1]}-{calendar.monthrange(_y, _m)[1]:02d}"
    return MONTHS, RAW, TLC, WEATHER_END, WEATHER_START


@app.cell
def _(time, urllib):
    def download(url, dest, retries=3):
        """Pobiera url do pliku dest. Pomija istniejące pliki; zapis przez plik .part (wznawialne)."""
        if dest.exists() and dest.stat().st_size > 0:
            return "już był"
        _tmp = dest.with_name(dest.name + ".part")
        for _attempt in range(retries):
            try:
                _req = urllib.request.Request(url, headers={"User-Agent": "bigdata-student-project/1.0"})
                with urllib.request.urlopen(_req, timeout=120) as _r, open(_tmp, "wb") as _f:
                    while _chunk := _r.read(1 << 20):
                        _f.write(_chunk)
                _tmp.rename(dest)
                return "pobrano"
            except Exception:
                if _attempt == retries - 1:
                    raise
                time.sleep(5 * (_attempt + 1))

    return (download,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Przejazdy NYC TLC

    Pliki z [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
    są publikowane jako Parquet — pobieramy je bez konwersji.
    """)
    return


@app.cell
def _(MONTHS, RAW, TLC, download, mo):
    _tasks = [(f"{TLC}/misc/taxi_zone_lookup.csv", RAW / "taxi_zone_lookup.csv")]
    for _mm in MONTHS:
        _tasks.append((f"{TLC}/trip-data/fhvhv_tripdata_{_mm}.parquet", RAW / f"fhvhv_tripdata_{_mm}.parquet"))
        _tasks.append((f"{TLC}/trip-data/yellow_tripdata_{_mm}.parquet", RAW / f"yellow_tripdata_{_mm}.parquet"))

    download_status = {}
    for _url, _dest in mo.status.progress_bar(_tasks, title="Pobieranie danych NYC TLC", show_eta=True):
        download_status[_dest.name] = download(_url, _dest)
    download_status
    return (download_status,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Pogoda (Open-Meteo, reanaliza ERA5)

    Godzinowe dane dla centrum Manhattanu (40,71° N, 74,01° W) w **czasie lokalnym Nowego Jorku**
    (`timezone=America/New_York`) — tak samo jak czasy kursów w danych TLC, więc można je łączyć bez przeliczania stref.
    """)
    return


@app.cell
def _(RAW, WEATHER_END, WEATHER_START, download, json, pl):
    WEATHER_JSON = RAW / f"weather_nyc_{WEATHER_START}_{WEATHER_END}.json"
    _url = (
        "https://archive-api.open-meteo.com/v1/archive"
        f"?latitude=40.7128&longitude=-74.0060&start_date={WEATHER_START}&end_date={WEATHER_END}"
        "&hourly=temperature_2m,precipitation,rain,snowfall,wind_speed_10m"
        "&timezone=America%2FNew_York"
    )
    weather_status = download(_url, WEATHER_JSON)

    _js = json.loads(WEATHER_JSON.read_text(encoding="utf-8"))
    weather = (
        pl.DataFrame(_js["hourly"])
        .with_columns(pl.col("time").str.to_datetime("%Y-%m-%dT%H:%M").cast(pl.Datetime("us")))
        .sort("time")
    )
    weather.write_parquet(RAW / "weather_nyc.parquet")
    weather_status, weather.head(5), f"{weather.height:,} godzin, jednostki: {_js.get('hourly_units')}"
    return (weather,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Co pobraliśmy? Liczba rekordów i rozmiar

    Liczbę wierszy odczytujemy z **metadanych Parquet** przez DuckDB — bez wczytywania danych do pamięci.
    """)
    return


@app.cell
def _(MONTHS, RAW, download_status, duckdb, pl):
    _ = download_status  # ta komórka ma się wykonać po pobraniu
    _rows = []
    for _kind in ["fhvhv", "yellow"]:
        for _mm in MONTHS:
            _p = RAW / f"{_kind}_tripdata_{_mm}.parquet"
            _n = duckdb.sql(f"SELECT count(*) FROM read_parquet('{_p.as_posix()}')").fetchall()[0][0]
            _rows.append({"zbior": _kind, "miesiac": _mm, "wiersze": _n, "MB": round(_p.stat().st_size / 1024**2, 1)})
    raw_summary = pl.DataFrame(_rows)
    n_hv_total = int(raw_summary.filter(pl.col("zbior") == "fhvhv")["wiersze"].sum())
    raw_summary
    return n_hv_total, raw_summary


@app.cell
def _(mo, n_hv_total, raw_summary):
    _n_all = int(raw_summary["wiersze"].sum())
    _mb = float(raw_summary["MB"].sum())
    mo.callout(
        mo.md(
            f"Uber + Lyft (HVFHV): **{n_hv_total:,}** kursów · razem z żółtymi taksówkami: **{_n_all:,}** rekordów · "
            f"**{_mb:,.0f} MB** na dysku. Wymóg projektu ≥ 10 mln rekordów: "
            f"**{'spełniony ✅' if n_hv_total >= 10_000_000 else 'NIE ❌'}**"
        ),
        kind="success" if n_hv_total >= 10_000_000 else "danger",
    )
    return


@app.cell
def _(MONTHS, RAW, duckdb):
    _p = (RAW / f"fhvhv_tripdata_{MONTHS[0]}.parquet").as_posix()
    duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{_p}')").pl().select("column_name", "column_type")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Najważniejsze kolumny HVFHV (słownik danych TLC):

    - `hvfhs_license_num` — firma: **HV0003 = Uber**, **HV0005 = Lyft**;
    - `request_datetime`, `on_scene_datetime`, `pickup_datetime`, `dropoff_datetime` — zamówienie, podjazd, start, koniec;
    - `PULocationID`, `DOLocationID` — strefy TLC (słownik w `taxi_zone_lookup.csv`);
    - `base_passenger_fare` — opłata pasażera **bez** podatków, opłat i napiwków; `driver_pay` — wypłata kierowcy (bez napiwków);
    - `trip_miles`, `trip_time` — dystans [mile] i czas kursu [s].

    **Dalej:** `02_jakosc.py` — raport jakości i zapis danych roboczych do `data/processed/`.
    """)
    return


if __name__ == "__main__":
    app.run()
