# Run in 64-bit PowerShell on the Power BI Desktop host.
$ErrorActionPreference = 'Stop'
if (-not [Environment]::Is64BitProcess) { throw 'Use 64-bit PowerShell.' }
$model = Get-Content -Raw -Encoding UTF8 (Join-Path $PSScriptRoot 'Shop.SemanticModel/model.bim') | ConvertFrom-Json
$queries = @((Get-Content -Raw -Encoding UTF8 (Join-Path $PSScriptRoot '../reports.sql')) -split ';' | ForEach-Object { $_.Trim() } | Where-Object { $_ })
if ($queries.Count -ne $model.model.tables.Count) { throw 'Report/query count mismatch.' }
$conn = New-Object System.Data.Odbc.OdbcConnection('DSN=ShopTrino')
try {
	$conn.Open()
	for ($i = 0; $i -lt $queries.Count; $i++) {
		$table = $model.model.tables[$i]
		$cmd = $conn.CreateCommand()
		try {
			$cmd.CommandText = $queries[$i]
			$cmd.CommandTimeout = 90
			$reader = $cmd.ExecuteReader()
			try {
				if ($reader.FieldCount -ne $table.columns.Count) { throw "Column count mismatch: $($table.name)" }
				for ($j = 0; $j -lt $reader.FieldCount; $j++) {
					if ($reader.GetName($j) -ine $table.columns[$j].name) { throw "Unexpected column: $($reader.GetName($j))" }
				}
				$count = 0
				while ($reader.Read()) {
					if ($i -eq 1) { Write-Output ("day={0} revenue={1}" -f $reader['day'], $reader['revenue']) }
					$count++
				}
				Write-Output ("OK: {0} ({1} rows)" -f $table.name, $count)
			} finally { $reader.Dispose() }
		} finally { $cmd.Dispose() }
	}
} finally { $conn.Dispose() }
