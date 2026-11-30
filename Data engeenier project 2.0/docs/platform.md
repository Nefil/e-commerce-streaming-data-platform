# Model, kontrakt i granice niezawodności

```mermaid
erDiagram
  customers ||--o{ orders : sklada
  orders ||--|{ order_items : zawiera
  products ||--o{ order_items : opisuje
  orders ||--o{ payments : ma_proby
  orders ||--o{ shipments : realizowane_przez
```

Każda tabela ma klucz główny `id`. FK wskazują odpowiednio `customer_id`, `order_id` lub `product_id`; dokładne typy i ograniczenia definiuje `application/migrations/versions/initial.py`. Zamówienie i pozycje zapisywane są w jednej transakcji; `unit_price` to cena przy zakupie. Blokada wiersza zamówienia szereguje zmiany statusu. Indeks częściowy dopuszcza co najwyżej jedną udaną płatność na zamówienie.

## Śledzenie jednej zmiany

Po początkowym snapshotcie Debezium czyta WAL przez slot `shop_cdc`. Temat to `ecommerce.public.<tabela>`, klucz to JSON z `id` wiersza. Kolejność Kafka dotyczy jednej partycji: zamówienie i jego płatności **nie** mają wspólnego globalnego offsetu. Broker demonstracyjny ma 3 partycje na temat, retencję 168 h i współczynnik replikacji 1. Awaria procesu to nie to samo co utrata wolumenu/dysku.

| Warstwa | Jednostka i reguły |
|---|---|
| Bronze | Jedna dostawa na `(topic, partition_id, kafka_offset)`, niezmieniony tekst klucza i wartości, czas Kafka. DLQ zachowuje ten sam identyfikator i powód błędu. |
| Silver | Jeden wiersz na klucz w tabeli źródłowej. `r/c/u` używają `after`, `d` używa `before` i zostawia znacznik `deleted`. Tombstone Kafka nie usuwa znacznika wersji. |
| Gold | `fact_orders`: zamówienie; `fact_order_items`: pozycja; `fact_payments`: próba. Wymiary: klient, produkt, dzień i metoda płatności. `hourly_sales`: godzina UTC utworzenia zamówienia. |

Spark rozstrzyga konflikt przez `(lsn, transaction.total_order, kafka_offset)` przy stabilnym kluczu i liczbie partycji. Wznawia offsety z checkpointu, nie z ręcznie ustawionego consumer group. `MERGE` zapobiega podwójnemu naliczeniu po ponowieniu partii. Dodatkowe pola są zachowane w Bronze i ignorowane w Silver; usunięcie wymaganego pola albo niezgodny typ kierują zdarzenie do DLQ. Zmiana kontraktu Silver wymaga jawnej migracji tabeli i parsera.

Godzina sprzedaży to **event time** (`orders.created_at`), nie czas otrzymania wiadomości. Nie stosujemy watermarku odcinającego późne korekty: nowsza wersja WAL może zmienić stary okres, stara wersja nie nadpisze nowszej. Gold jest przeliczane z aktualnego Silver; to prosty wariant demonstracyjny, nie optymalizacja dla dużej skali. Atomowość Iceberg dotyczy pojedynczej tabeli, nie wszystkich tabel Gold razem.

Sprzedaż obejmuje `PAID`, `SHIPPED`, `DELIVERED`; zwrot całego zamówienia wycofuje jego wartość z okresu zakupu. AOV to średnia tylko dla naliczonych sprzedaży. Skuteczność płatności liczona jest po próbach. Realizacja kończy się doręczeniem ostatniej przesyłki. Aktywny kupujący to unikalny klient, który złożył zamówienie danego dnia, niezależnie od wyniku płatności.

## Próby awarii i diagnostyka

| Próba | Oczekiwany dowód |
|---|---|
| Wyłącz Spark, zmień cenę i dodaj płatności | Po restarcie ten sam identyfikator checkpointu; jedno zamówienie za pierwotną kwotę. |
| Powtórz `PAID`, potem opublikuj starsze `PENDING` | W Bronze kolejne dostawy, w Gold jeden rekord `PAID`. |
| Wyślij nieprawidłowy JSON | Rekord z opisem błędu w `lake.bronze.dlq`, brak wpływu na sprzedaż. |
| Wyłącz broker i zapisz zamówienie | Po starcie brokera i wznowieniu konektora rekord pojawia się w Gold. Warunek: zachowany WAL/slot oraz trwałe offsety. |
| Usuń nieużywany produkt | `deleted=true` w Silver, brak produktu w wymiarze Gold. |

Obserwuj logi Connect i rozmiar WAL przy dłuższej awarii. Gdy offset wypadnie poza retencję Kafka, Spark ma zgłosić utratę danych (`failOnDataLoss`), nie udawać sukcesu. Odbudowa po utracie wolumenu wymaga kopii albo kontrolowanego nowego snapshotu; nie kasuj samego checkpointu w działającej instalacji. Lag na dashboardzie odpowiada ostatniej zakończonej mikropartii, a nie bieżącemu niezależnemu pomiarowi brokera.
