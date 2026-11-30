"""Generate an offline HTML report from live Trino results, without OLTP access."""
import csv
import html
import io
import subprocess
from pathlib import Path

folder = Path(__file__).resolve().parent
parts = ['<!doctype html><meta charset=utf-8><title>Sprzedaż sklepu</title><style>body{font:16px system-ui;margin:3rem}td,th{padding:.3rem 1rem;text-align:right}th{background:#def}</style><h1>Sprzedaż sklepu · PLN · UTC</h1>']
titles = ['Sprzedaż godzinowa', 'Sprzedaż dzienna', 'Sprzedaż miesięczna', 'Najpopularniejsze produkty', 'Płatności', 'Wysyłka', 'Nowi klienci', 'Zwroty, anulowania, kupujący i czas realizacji']
queries = [q.strip() for q in (folder / 'reports.sql').read_text(encoding='utf-8').split(';') if q.strip()]
for title, query in zip(titles, queries, strict=True):
    output = subprocess.check_output(['docker', 'compose', 'exec', '-T', 'trino', 'trino', '--output-format', 'CSV_HEADER', '--execute', query], cwd=folder.parent, text=True, encoding='utf-8')
    parts.append(f'<h2>{title}</h2><table>')
    for index, row in enumerate(csv.reader(io.StringIO(output))):
        tag = 'td' if index else 'th'
        parts.append('<tr>' + ''.join(f'<{tag}>{html.escape(v)}</{tag}>' for v in row) + '</tr>')
    parts.append('</table>')
(folder / 'dashboard.html').write_text('\n'.join(parts), encoding='utf-8')