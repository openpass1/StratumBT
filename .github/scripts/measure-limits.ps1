# Two isolated test processes. Neither opens a user profile or a public socket.
$ErrorActionPreference = 'Stop'
$executables = @(cargo +stable test --locked -p shardis --lib --no-run --message-format=json |
    Where-Object { $_ -like '*"executable":"*' } |
    ConvertFrom-Json |
    Where-Object { $_.target.name -eq 'shardis' -and $_.profile.test })
if ($LASTEXITCODE -ne 0 -or $executables.Count -ne 1) {
    throw 'Expected exactly one Shardis library test executable'
}

foreach ($name in 'measure_live_limits', 'window::measure_minimized_live_limits') {
    $test = "engine::shardis::state::changes::$name"
    $runner = [System.Diagnostics.Process]::new()
    $runner.StartInfo.FileName = $executables[0].executable
    $runner.StartInfo.Arguments = "--ignored --exact $test --nocapture --test-threads=1"
    $runner.StartInfo.UseShellExecute = $false
    $runner.StartInfo.CreateNoWindow = $true
    $runner.StartInfo.RedirectStandardOutput = $true
    $elapsed = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        if (-not $runner.Start()) { throw "Failed to start $test" }
        $output = $runner.StandardOutput.ReadToEndAsync()
        $peak = 0L
        $cpu = 0.0
        while (-not $runner.WaitForExit(100)) {
            if ($elapsed.Elapsed.TotalSeconds -gt 75) {
                $runner.Kill()
                throw "Timed out running $test"
            }
            $runner.Refresh()
            try {
                $peak = [Math]::Max($peak, $runner.PeakWorkingSet64)
                $cpu = $runner.TotalProcessorTime.TotalMilliseconds
            } catch {
                if (-not $runner.HasExited) { throw }
            }
        }
        $elapsed.Stop()
        $report = $output.GetAwaiter().GetResult()
        Write-Output $report
        if ($runner.ExitCode -ne 0 -or $report -notmatch 'test result: ok\. 1 passed' -or
            $report -notmatch 'live upload switches=' -or $peak -le 0) {
            throw "Missing measurement or failed test $test"
        }
        if ($name.StartsWith('window::') -and $report -notmatch 'confirmed minimized samples=') {
            throw 'Window was not confirmed minimized'
        }
        Write-Output ("resources {0} elapsed_ms={1} sampled_cpu_ms={2:F1} peak_working_set_kib={3:F0}" -f
            $name, $elapsed.ElapsedMilliseconds, $cpu, ($peak / 1KB))
    } finally {
        $runner.Dispose()
    }
}
