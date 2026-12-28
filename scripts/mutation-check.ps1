# Breaks one rule at a time, in a temporary copy of the source, and checks that the tests notice.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\mutation-check.ps1 [-From 1] [-To 99]
param([int]$From = 1, [int]$To = 99)

$ErrorActionPreference = 'Stop'
$env:MSBUILDDISABLENODEREUSE = '1'
$env:POOLGATE_TEST_PATIENCE = '15' # A broken proxy often answers nothing. Do not wait two minutes for that.
$root = Split-Path -Parent $PSScriptRoot
$work = Join-Path ([IO.Path]::GetTempPath()) "poolgate-mutants-$PID"
$ledger = 'PoolGate.Core\ReplyLedger.cs'
$statements = 'PoolGate.Core\PreparedStatements.cs'
$session = 'PoolGate.Proxy\ClientSession.cs'
$pool = 'PoolGate.Proxy\ServerPool.cs'

$mutants = @(
    @{ Name = 'Release at the first ReadyForQuery, whatever is still in the pipeline'; File = $ledger; Tests = 'ReplyLedger|Packets_of_every_size'
       Edits = @(, @('IsCountable && _owed.Count == 0 && ', 'IsCountable && ')) }
    @{ Name = 'Release although a transaction is open'; File = $ledger; Tests = 'ReplyLedger|Three_hundred|Nothing_is_left'
       Edits = @(, @(' && !InCopyIn && Status == ''I''', ' && !InCopyIn')) }
    @{ Name = 'No DISCARD ALL between two clients'; File = 'PoolGate.Proxy\ServerConnection.cs'; Tests = 'Nothing_is_left|Three_hundred'
       Edits = @(, @('        await RunCleanupAsync("DISCARD ALL", cancel).ConfigureAwait(false);', '')) }
    @{ Name = 'A connection that could not be cleaned is used again'; File = $pool; Tests = 'after_any_byte|keeps_its_place'
       Edits = @(, @("            clean = false;`n            server.Break(`"it could not be cleaned: `" + e.Message);", '            clean = true;')) }
    @{ Name = 'A connection with half a message in it is used again'; File = $session; Tests = 'after_any_byte'
       Edits = @(, @('if (_partlySent || _stagedCount > 0)', 'if (_stagedCount < 0)')) }
    @{ Name = 'Release while the client is still sending a message'; File = $session; Tests = 'middle_of_a_message'
       Edits = @(, @('if (_forwarding || !_ledger.IsSettled)', 'if (!_ledger.IsSettled)')) }
    @{ Name = 'A delayed release is skipped if the next request is already there'; File = $session; Tests = 'delayed_release'
       Edits = @(, @('if (ReleaseIsDelayed())', 'if (_stagedCount < 0)')) }
    @{ Name = 'Do not wait for cancel requests before the next client'; File = $pool; Tests = 'CancelTests'
       Edits = @(, @('clean = await server.CancelsArrivedAsync().ConfigureAwait(false);', 'clean = true;')) }
    @{ Name = 'The secret of a cancel request is not checked'; File = 'PoolGate.Proxy\ProxyServer.cs'; Tests = 'wrong_secret'
       Edits = @(, @('if (CryptographicOperations.FixedTimeEquals(expected, secret.Span))', 'if (secret.Length == 4)')) }
    @{ Name = 'A Sync inside a COPY is counted as usual'; File = $ledger; Tests = 'ReplyLedger|Broken_or_unsupported'
       Edits = @(@("                    IsCountable = false;`n", ''), @('            IsCountable &= next != Frontend.Sync;', '')) }
    @{ Name = 'COPY data that comes too late counts as a request'; File = $ledger; Tests = 'ReplyLedger|Random_pipelines'
       Edits = @(, @("while (_owed.Count > 0 && _owed.First.Type is Frontend.CopyData or Frontend.CopyDone or Frontend.CopyFail)", 'while (false)')) }
    @{ Name = 'After an error, later messages of the batch still count'; File = $ledger; Tests = 'ReplyLedger|Random_pipelines'
       Edits = @(, @('_skipping = _owed.Count == 0;', '_skipping = false;')) }
    @{ Name = 'One connection too many'; File = $pool; Tests = 'Three_hundred|keeps_its_place'
       Edits = @(, @('_places < Options.Size', '_places <= Options.Size')) }
    @{ Name = 'The place is free before PostgreSQL has closed the connection'; File = $pool; Tests = 'keeps_its_place'
       Edits = @(@("        await server.CloseAsync(_closed.Token).ConfigureAwait(false);`n", ''),
                 @("            _all.Remove(server);`n            FreePlace();`n        }", "            _all.Remove(server);`n            FreePlace();`n        }`n`n        await server.CloseAsync(_closed.Token).ConfigureAwait(false);")) }
    @{ Name = 'Last come, first served'; File = $pool; Tests = 'First_come'
       Edits = @(, @('_waiting.AddLast(waiter)', '_waiting.AddFirst(waiter)')) }
    @{ Name = 'Idle connections are not checked before use'; File = $pool; Tests = 'QueueTests.A_client_whose'
       Edits = @(@('if (!server.Stream.HasNews())', 'if (server.Id > 0)'), @("`n                || s.Stream.HasNews());", ');')) }
    @{ Name = 'Statements are not prepared again on another connection'; File = $statements; Tests = 'PreparedStatementTests'
       Edits = @(, @('if (_pending.ContainsKey(name) ||', 'if (name.Length >= 0 || _pending.ContainsKey(name) ||')) }
    @{ Name = 'A statement whose batch failed is remembered'; File = $ledger; Tests = 'Names_behave|Random_pipelines'
       Edits = @(, @("            statements?.Discard(_owed.First.Change);`n            _owed.RemoveFirst();", "            statements?.Confirm(_owed.First.Change);`n            _owed.RemoveFirst();")) }
    @{ Name = 'The client is not told that its setting has ended'; File = $session; Tests = 'told_when_its_setting'
       Edits = @(, @('var corrections = ParameterStatus(corrected, _greeting);', 'var corrections = ParameterStatus([], _greeting);')) }
    @{ Name = 'Replies are queued in memory for a slow client'; File = $session; Tests = 'slow_reader'
       Edits = @(@('await _client.WriteAsync(bytes, _stop.Token).ConfigureAwait(false);', "var copy = bytes.ToArray();`n            _queue = Later(_queue, copy);`n            await Task.Yield();"),
                 @('    // ---- The end ----', "    private Task _queue = Task.CompletedTask;`n`n    private async Task Later(Task earlier, byte[] copy)`n    {`n        await earlier.ConfigureAwait(false);`n        await _client.WriteAsync(copy, _stop.Token).ConfigureAwait(false);`n    }`n`n    // ---- The end ----")) }
    @{ Name = 'Any password is right'; File = 'PoolGate.Core\Scram.cs'; Tests = 'Wrong_passwords'
       Edits = @(, @('return CryptographicOperations.FixedTimeEquals(SHA256.HashData(clientKey), _verifier.StoredKey)', 'return clientKey.Length == 32')) }
)

# A test host that is stopped because it hangs leaves its PostgreSQL behind. Only servers from the copy are stopped.
function Stop-Leftovers {
    $folder = Split-Path -Leaf $work
    Get-CimInstance Win32_Process -Filter "Name = 'postgres.exe'" | Where-Object { $_.ExecutablePath -like "*$folder*" } |
        ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
}

function Get-Failures([string]$Tests) {
    $filter = ($Tests -split '\|' | ForEach-Object { "FullyQualifiedName~$_" }) -join '|'
    # Into a file and not a pipe: a PostgreSQL that is left behind would keep the pipe open forever.
    $log = Join-Path $work 'tests.log'
    $arguments = "test `"$(Join-Path $work 'tests\PoolGate.Tests')`" -c Release --no-build --nologo --filter `"$filter`" " +
        "--blame-hang --blame-hang-timeout 60s --blame-hang-dump-type none --results-directory `"$(Join-Path $work 'results')`""
    $run = Start-Process dotnet $arguments -NoNewWindow -PassThru -RedirectStandardOutput $log -RedirectStandardError "$log.err"
    $null = $run.Handle
    $run.WaitForExit()
    Stop-Leftovers
    $output = Get-Content $log, "$log.err"
    if (-not ($output -match 'Total tests:|Failed!|Passed!|aborted')) { throw "The tests did not run: $($output | Select-Object -Last 5)" }
    @($output | Where-Object { $_ -match '^\s+Failed ' } | ForEach-Object { ($_ -replace '^\s+Failed ([\w.]+\.)?(\w+).*', '$2') } | Select-Object -Unique)
    # The line after "Error Message:" is the reason. A broken proxy may just stay silent, but so may a busy machine.
    $reasons = @($output | Select-String '^\s*Error Message:' -Context 0, 1 | ForEach-Object { $_.Context.PostContext[0] })
    if ($reasons.Count -gt 0 -and -not ($reasons -notmatch 'Waited \d+ s|No reply within')) { '(only because an answer never came)' }
    if ($output -match 'aborted') {
        $running = @($output -match '^\s*PoolGate\.Tests\.')[-1] -replace '^.*Tests\.(\w+).*$', '$1'
        "(stopped after 60 s without progress$(if ($running) { ": $running" }))"
    }
}

$missed = 0
$count = 0
New-Item -ItemType Directory -Force $work | Out-Null
try {
    foreach ($item in 'Directory.Build.props', '.editorconfig', 'PoolGate.sln') { Copy-Item (Join-Path $root $item) $work }
    foreach ($folder in 'src', 'tests') {
        robocopy (Join-Path $root $folder) (Join-Path $work $folder) /E /XD bin obj /NFL /NDL /NJH /NJS /NP | Out-Null
    }

    # The copy uses the PostgreSQL that is already here, if there is one.
    $binaries = Join-Path $root '.postgres\binaries'
    if (Test-Path $binaries) { robocopy $binaries (Join-Path $work '.postgres\binaries') /E /NFL /NDL /NJH /NJS /NP | Out-Null }

    for ($number = $From; $number -le [Math]::Min($To, $mutants.Count); $number++) {
        $mutant = $mutants[$number - 1]
        $path = Join-Path $work (Join-Path 'src' $mutant.File)
        $original = [IO.File]::ReadAllText($path)
        $source = $original.Replace("`r`n", "`n")
        foreach ($edit in $mutant.Edits) {
            $old = $edit[0].Replace("`r`n", "`n")
            if (([regex]::Matches($source, [regex]::Escape($old))).Count -ne 1) {
                throw "Mutant '$($mutant.Name)' no longer matches exactly one place in $($mutant.File): $old"
            }

            $source = $source.Replace($old, $edit[1])
        }

        [IO.File]::WriteAllText($path, $source)
        $build = dotnet build (Join-Path $work 'tests\PoolGate.Tests') -c Release -m:1 --nologo -v q -p:TreatWarningsAsErrors=false -p:EnforceCodeStyleInBuild=false -p:UseSharedCompilation=false
        if ($LASTEXITCODE -ne 0) { $build | Select-Object -Last 5; throw "Mutant '$($mutant.Name)' does not compile." }

        $failed = @(Get-Failures $mutant.Tests)
        "$number. $($mutant.Name): $(if ($failed.Count) { 'caught by' } else { 'NOT CAUGHT' })"
        $failed | ForEach-Object { "    $_" }
        if ($failed.Count -eq 0) { $missed++ }
        $count++
        [IO.File]::WriteAllText($path, $original)
    }
}
finally {
    Stop-Leftovers
    Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue
}

"$count mutants, $missed not caught"
exit $missed
