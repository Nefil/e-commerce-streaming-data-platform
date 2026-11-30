"""Build an editable Power BI Desktop project from the same SQL as the HTML report."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BASE = 'https://developer.microsoft.com/json-schemas/fabric/item/'
PAGES = [
    ('Sprzedaż godzinowa', 'order_hour:dateTime orders_count:int64 revenue:decimal aov:double cancellations:int64'),
    ('Sprzedaż dzienna', 'day:dateTime revenue:decimal'),
    ('Sprzedaż miesięczna', 'month:dateTime revenue:decimal'),
    ('Najpopularniejsze produkty', 'name:string units:int64 revenue:decimal'),
    ('Płatności', 'failed:int64 success_pct:double'),
    ('Wysyłka', 'cancelled_pct:double avg_seconds_to_ship:double'),
    ('Nowi klienci', 'day:dateTime new_customers:int64'),
    ('Zwroty i realizacja', 'day:dateTime returned_orders:int64 cancelled_orders:int64 active_buyers:int64 fulfillment_seconds:double'),
]


def write(path, data):
    dest = ROOT / path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def build():
    queries = [q.strip() for q in (ROOT.parent / 'reports.sql').read_text(encoding='utf-8-sig').split(';') if q.strip()]
    write('Shop.pbip', {'version': '1.0', 'artifacts': [{'report': {'path': 'Shop.Report'}}], 'settings': {'enableAutoRecovery': True}})
    write('Shop.Report/definition.pbir', {'version': '4.0', 'datasetReference': {'byPath': {'path': '../Shop.SemanticModel'}}})
    write('Shop.SemanticModel/definition.pbism', {'version': '1.0', 'settings': {}})
    prefix = 'Shop.Report/definition/'
    def pbir(filename, schema, data):
        write(prefix + filename, {'$schema': BASE + 'report/definition/' + schema + '/schema.json', **data})

    pbir('version.json', 'versionMetadata/1.0.0', {'version': '2.0.0'})
    pbir('report.json', 'report/2.0.0', {'themeCollection': {'baseTheme': {'name': 'CY24SU06', 'reportVersionAtImport': '5.55', 'type': 'SharedResources'}}})
    ids, tables = [], []
    for i, ((title, spec), query) in enumerate(zip(PAGES, queries, strict=True)):
        page = f'Page{i:02d}'
        ids.append(page)
        folder = 'pages/' + page + '/'
        pbir(folder + 'page.json', 'page/1.0.0', {'name': page, 'displayName': title, 'displayOption': 'FitToPage', 'height': 720, 'width': 1280})
        columns, projections = [], []
        for field in spec.split():
            name, kind = field.split(':')
            columns.append({'name': name, 'dataType': kind, 'sourceColumn': name, 'summarizeBy': 'none'})
            projections.append({'field': {'Column': {'Expression': {'SourceRef': {'Entity': title}}, 'Property': name}}, 'queryRef': title + '.' + name})
        expr = 'Odbc.Query("dsn=ShopTrino", "' + query.replace('"', '""') + '")'
        tables.append({'name': title, 'columns': columns, 'partitions': [{'name': title, 'mode': 'import', 'source': {'type': 'm', 'expression': expr}}]})
        pbir(folder + 'visuals/Table/visual.json', 'visualContainer/2.0.0', {'name': 'Table', 'position': {'x': 24, 'y': 24, 'z': 0, 'width': 1232, 'height': 670}, 'visual': {'visualType': 'tableEx', 'query': {'queryState': {'Values': {'projections': projections}}}}})
    pbir('pages/pages.json', 'pagesMetadata/1.0.0', {'pageOrder': ids, 'activePageName': ids[0]})
    write('Shop.SemanticModel/model.bim', {'name': 'Shop', 'compatibilityLevel': 1600, 'model': {'culture': 'pl-PL', 'defaultPowerBIDataSourceVersion': 'powerBI_V3', 'tables': tables}})


if __name__ == '__main__':
    build()
