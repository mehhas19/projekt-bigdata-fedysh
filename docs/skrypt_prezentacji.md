# Skrypt prezentacji (3 minuty) — Mykhailo Fedysh

Slajd 1 (~40 s)
Dzień dobry. Sprawdzam, kto zarabia na kursie w Nowym Jorku: jaką część opłaty pasażera zatrzymuje Uber albo Lyft, ile dostaje kierowca i jak to wygląda na tle żółtej taksówki. Dane to publiczne rejestry NYC TLC za styczeń–marzec 2025: 60,3 mln kursów Ubera i Lyfta, razem z żółtymi taksówkami 71,5 mln rekordów, około 1,6 GB. Największy problem jakości: 611 tysięcy kursów, które według danych ruszyły przed zamówieniem — odrzuciłem je; razem usunąłem 1,16% rekordów i mediana prawie się nie zmieniła.

Slajd 2 (~45 s)
Do jakości i zapisu użyłem DuckDB — SQL prosto na plikach Parquet. Do analizy Polars w trybie lazy ze streamingiem. Dane robocze zapisałem w Parquet z kompresją zstd, partycjami po miesiącu i sortowaniem po czasie. Pomiar: wczytanie jednego miesiąca w trybie eager to 1,8 s i prawie 3 GB pamięci, a całość to około 8,6 GB. To samo zapytanie w DuckDB na surowych plikach trwa 0,20 s, a w Polars na danych roboczych 0,13 s — bo czytam tylko jedną partycję. Rozmiar na dysku się nie zmniejszył, zyskałem szybkość, nie objętość.

Slajd 3 (~60 s)
Platforma zatrzymuje 25,3% opłaty przy Uberze i 22,1% przy Lyfcie — różnica 3,2 punktu procentowego, a Uber ma 74% kursów. Na Manhattanie opłata za milę to 6,17 dolara u Ubera i 6,50 u żółtej taksówki, ale kursy Ubera są dwa razy dłuższe. Przy opadach średnie oczekiwanie na Ubera rośnie z 4,6 do 5,4 minuty, mimo że kursów na godzinę jest więcej. To korelacja, nie dowód przyczyny.

Slajd 4 (~35 s)
Rekomendacje: regulator powinien monitorować udział platformy dla każdej firmy; kierowca — oceniać zlecenia po wypłacie za godzinę i milę, a nie po stałej prowizji; operator — w deszczu wcześniej zachęcać kierowców premią. Ograniczenia: driver_pay nie zawiera kosztów kierowcy, żółta taksówka nie ma wypłaty w danych, mam tylko trzy zimowe miesiące i pogodę z jednego punktu. Dziękuję.

## Możliwe pytania na obronie

- Dlaczego DuckDB, a dlaczego Polars? — SQL na plikach do jakości/zapisu i weryfikacji, lazy/streaming do analizy; każdy wynik policzony drugi raz w innym narzędziu (assert).
- Dlaczego udział platformy to suma/suma, a nie średnia? — ważony wartością kursów; mediana per kurs (28,9%) różni się, bo część kursów ma wypłatę większą niż opłata.
- Dlaczego Parquet nie jest mniejszy? — dodałem kolumny wyliczone i sortowanie; cel to szybkość zapytań i partycje.
- Co robi `join_asof`? — do godziny przypisuje ostatni odczyt pogody nie późniejszy niż jej początek (tolerancja 1 h).
- Czemu nie porównujesz napiwków? — Yellow rejestruje napiwki tylko dla kart, HVFHV liczy inaczej.
