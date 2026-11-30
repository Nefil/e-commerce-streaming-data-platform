# E-commerce Streaming Data Platform

Jak zmienia się sprzedaż sklepu, gdy płatność się nie powiedzie, zamówienie zostanie wysłane albo klient je zwróci? Platforma odtwarza stan zamówień ze zmian w bazie sklepu. Raportowanie nie odpytuje operacyjnego PostgreSQL.

```mermaid
flowchart LR
  API[FastAPI + generator] --> PG[(PostgreSQL)]
  PG -->|WAL| CDC[Debezium / Kafka Connect] --> K[Kafka: 6 tematów] --> S[Spark Structured Streaming]
  S --> B[Bronze + DLQ] --> V[Silver: ostatni stan] --> G[Gold: fakty i wymiary]
  G --> T[Trino] --> BI[Power BI / raport HTML]
  S --> P[Prometheus] --> F[Grafana]
```

Wszystkie trzy warstwy to tabele Iceberg na MinIO, z katalogiem REST. [Model i kontrakty](docs/platform.md).

**Demo bez instalacji:** pobierz [raport HTML](docs/demo/dashboard.html) i otwórz go w przeglądarce. To statyczny wynik [testu E2E na danych syntetycznych](https://github.com/Nefil/e-commerce-streaming-data-platform/actions/runs/46527922943), a nie bieżący stan Twojego sklepu.

## Uruchomienie demonstracji

Potrzebne: Git, Docker z Compose v2 w trybie kontenerów Linux, Python 3.12 na hoście oraz dostęp do rejestrów obrazów i Maven (pierwszy start Sparka). Zarezerwuj kilka rdzeni i co najmniej 8 GB RAM dla Dockera. Dane, nazwy i hasła są demonstracyjne — nie wystawiaj usług do Internetu.

```sh
git clone https://github.com/Nefil/e-commerce-streaming-data-platform.git
cd "e-commerce-streaming-data-platform/Data engeenier project 2.0"
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

`migrate`, `register` i `bucket` powinny zakończyć się kodem 0; `spark` może potrzebować kilku minut na pobranie bibliotek. Dokumentacja API: http://localhost:8000/docs. Następnie:

```sh
docker compose exec -T api python -m application.generate --orders 50
docker compose exec -T trino trino --execute "SELECT * FROM lake.gold.hourly_sales ORDER BY order_hour DESC"
python analytics/dashboard.py
```

Otwórz `analytics/dashboard.html`. Jeśli Gold jest jeszcze puste, poczekaj na zakończenie mikropartii i ponów zapytanie. Dla kontroli jednego zamówienia odczytaj jego `id` przez `GET /orders`, potem porównaj `lake.bronze.events` (pole `key`), `lake.silver.orders.id` i `lake.gold.fact_orders.order_id`.

**Power BI Desktop:** zainstaluj zgodny z Trino sterownik ODBC 64-bit i utwórz DSN `ShopTrino` (host `localhost`, port `8080`, katalog `lake`, użytkownik `analyst`, lokalne HTTP bez TLS). Sprawdź połączenie w administratorze ODBC. Otwórz `analytics/powerbi/Shop.pbip` w Desktop z obsługą PBIP i PBIR, wybierz ten DSN i odśwież. Osiem stron pokazuje wyniki z Trino w trybie importu, nie dane live. Po zmianie `reports.sql` uruchom `python analytics/powerbi/build.py`, aby odtworzyć definicje raportu. Generator nadpisuje wygenerowane strony.

Przed odświeżeniem Power BI uruchom w 64-bitowym PowerShellu `& './analytics/powerbi/check-odbc.ps1'`. Skrypt wykonuje osiem zapytań przez `ShopTrino`, sprawdza kolumny i wypisuje sprzedaż według dnia. `IM002` oznacza, że menedżer ODBC nie znajduje DSN lub jego sterownika. Aby zakończyć odbiór, na niezmieniających się danych odśwież raport w Desktop i porównaj stronę „Sprzedaż dzienna” z wynikiem skryptu. Sam test ODBC nie potwierdza odświeżenia Desktop.

**Grafana:** http://localhost:3000 → Dashboards → Sklep. Domyślne lokalne logowanie Grafany: `admin` / `admin`; zmień hasło przy pierwszym wejściu. Panele pokazują ruch, DLQ, czas partii, ostatni zmierzony lag oraz restarty, nie przychód sklepu.

## Testy i odtwarzanie

```sh
python -m unittest discover -s tests/unit -v
python tests/e2e.py
```

Drugi test wymaga działającego **jednorazowego** stosu: tworzy fikcyjne dane, zatrzymuje Spark i Kafka oraz wysyła błędny JSON. Nie uruchamiaj go na współdzielonym brokerze. Przepływ CI oddziela lint/testy jednostkowe/build od pełnej integracji, która eksportuje dashboard jako artefakt `raport-sprzedazy`. Wyniki: [GitHub Actions](https://github.com/Nefil/e-commerce-streaming-data-platform/actions).

`docker compose logs --tail=100 register connect spark catalog` pomaga odróżnić brak konektora od problemu zapisu. Status zadania CDC: `docker compose run --rm --no-deps register -fsS http://connect:8083/connectors/shop/status`. `docker compose down` zachowuje wolumeny. **`docker compose down -v` usuwa bazę, broker, obiekty i checkpointy** — tylko do świadomego resetu demonstracji.
