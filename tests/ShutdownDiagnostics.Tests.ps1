$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$scriptPath = Join-Path $PSScriptRoot '..\ffmpeg_h265.ps1'
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($scriptPath, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count) { throw ($parseErrors.Message -join "`n") }

foreach ($name in @('LogLevel', 'OutputTarget', 'Write-ParallelLog', 'Write-VerboseParallelLog', 'Unregister-QueuedFileMutex', 'Stop-ParallelExecution')) {
  $node = $ast.Find({
      param($candidate)
      ($candidate -is [System.Management.Automation.Language.TypeDefinitionAst] -or
      $candidate -is [System.Management.Automation.Language.FunctionDefinitionAst]) -and $candidate.Name -eq $name
    }, $true)
  if (-not $node) { throw "Missing definition: $name" }
  . ([scriptblock]::Create($node.Extent.Text))
}

function Assert-True {
  param([bool]$Condition, [string]$Message)
  if (-not $Condition) { throw $Message }
}

function New-LiveProcess {
  $process = [System.Diagnostics.Process]::new()
  $process.StartInfo.FileName = (Get-Process -Id $PID).Path
  $process.StartInfo.UseShellExecute = $false
  $process.StartInfo.CreateNoWindow = $true
  foreach ($argument in @('-NoProfile', '-Command', 'Start-Sleep -Seconds 120')) {
    $process.StartInfo.ArgumentList.Add($argument)
  }
  $null = $process.Start()
  return $process
}

$tempLog = Join-Path ([System.IO.Path]::GetTempPath()) "ffmpeg_shutdown_test_$([guid]::NewGuid().ToString('N')).log"
$script:LogEnabled = $true
$script:LogMutex = $null
$script:LogMutexName = "ffmpeg_shutdown_test_$([guid]::NewGuid().ToString('N'))"
$script:logFilePath = $tempLog
$script:StopRequested = $false
$script:QueuedFileMutexes = @{}
$LogVerbose = $false
$processes = [System.Collections.Generic.List[System.Diagnostics.Process]]::new()

try {
  # Reproduces the original crash shape: live Running + Testing processes must be killed,
  # and the killed-process cleanup must not leak WaitForExit(int) booleans into the return value.
  $stateTable = @{}
  foreach ($id in 1..3) {
    $encode = New-LiveProcess
    $test = New-LiveProcess
    $processes.Add($encode)
    $processes.Add($test)
    $stateTable[$id] = [pscustomobject]@{
      Id = $id; State = $(if ($id -eq 1) { 'Running' } else { 'Testing' })
      Process = $(if ($id -eq 1) { $encode } else { $null })
      TestProcess = $test; Status = ''
    }
    if ($id -ne 1) { $encode.Kill(); [void]$encode.WaitForExit(5000) }
  }

  $pendingQueue = [System.Collections.Generic.Queue[object]]::new()
  foreach ($name in @('a.mkv', 'b.mkv')) {
    $pendingQueue.Enqueue([pscustomobject]@{ Item = [pscustomobject]@{ FullName = $name } })
  }
  $candidateQueue = [System.Collections.Generic.Queue[object]]::new()
  $candidateQueue.Enqueue([pscustomobject]@{ FullName = 'c.mkv' })

  $canceled = Stop-ParallelExecution -StateTable $stateTable -PendingQueue $pendingQueue -CandidateQueue $candidateQueue -Reason 'Regression test'

  Assert-True (-not ($canceled -is [array])) "Stop-ParallelExecution must return a scalar, got [$($canceled.GetType().Name)] = '$canceled'."
  Assert-True ($canceled -is [int]) 'Stop-ParallelExecution must return an int.'
  Assert-True ($canceled -eq 3) "Canceled count must be 3, got $canceled."

  # The original failure: int += <leaked array> threw op_Addition inside the catch block.
  $total = 0
  $total += $canceled
  Assert-True ($total -eq 3) 'Accumulating the shutdown result must not throw.'

  foreach ($entry in $stateTable.Values) {
    Assert-True ($entry.Status -eq 'Canceled') 'Active jobs must be marked canceled.'
    Assert-True ($null -eq $entry.TestProcess) 'Killed test processes must be cleared.'
  }
  foreach ($process in $processes) {
    Assert-True $process.HasExited 'Stop-ParallelExecution must terminate every live child process.'
  }

  # A cleanup fault must not mask the originating exception.
  $catchNode = $ast.Find({
      param($candidate)
      $candidate -is [System.Management.Automation.Language.CatchClauseAst] -and
      $candidate.Body.Extent.Text -like '*Unhandled exception*'
    }, $true)
  Assert-True ($null -ne $catchNode) 'Could not locate the top-level unhandled-exception catch block.'

  $catchBody = $catchNode.Body.Extent.Text
  $logIndex = $catchBody.IndexOf('Write-ParallelLog -Message $originalFailure.Exception.Message')
  $cleanupIndex = $catchBody.IndexOf('Stop-ParallelExecution')
  Assert-True (($logIndex -ge 0) -and ($cleanupIndex -ge 0)) 'Catch block must log the failure and run cleanup.'
  Assert-True ($logIndex -lt $cleanupIndex) 'The originating error must be logged before shutdown cleanup runs.'

  $sync = @{}; $pending = $null; $candidates = $null; $canceledPendingCount = 0
  function Stop-ParallelExecution { param($StateTable, $PendingQueue, $CandidateQueue, $Reason) throw 'simulated cleanup failure' }
  $rethrown = $null
  try {
    & ([scriptblock]::Create("try { throw 'original root cause' } catch $catchBody"))
  }
  catch { $rethrown = $_ }

  Assert-True ($null -ne $rethrown) 'The catch block must rethrow.'
  Assert-True ($rethrown.Exception.Message -like '*original root cause*') "Rethrown error must be the root cause, got '$($rethrown.Exception.Message)'."
  $log = Get-Content -LiteralPath $tempLog -Raw
  Assert-True ($log.Contains('original root cause')) 'Root cause must reach the log even when cleanup fails.'
  Assert-True ($log.Contains('Shutdown cleanup after the unhandled exception also failed: simulated cleanup failure')) 'Cleanup failure must be reported separately.'

  # Guard every bare WaitForExit(timeout) call, since each returns a bool that leaks to the pipeline.
  $findLeaks = {
    param($RootAst)
    return @($RootAst.FindAll({
          param($candidate)
          $candidate -is [System.Management.Automation.Language.InvokeMemberExpressionAst] -and
          "$($candidate.Member)" -eq 'WaitForExit' -and $candidate.Arguments -and
          ($candidate.Parent -is [System.Management.Automation.Language.CommandExpressionAst])
        }, $true))
  }

  # Verify the detector before trusting a clean result on the real script.
  $sampleAst = [System.Management.Automation.Language.Parser]::ParseInput(
    "try { `$p.WaitForExit(5000) } catch { }`ntry { [void]`$p.WaitForExit(5000) } catch { }`nif (-not `$p.WaitForExit(10)) { }`n`$p.WaitForExit()",
    [ref]$null, [ref]$null)
  $sampleLeaks = @(& $findLeaks $sampleAst)
  Assert-True ($sampleLeaks.Count -eq 1) "Leak detector must flag exactly the unguarded call, found $($sampleLeaks.Count)."

  $leaks = @(& $findLeaks $ast)
  $leakLines = if ($leaks.Count -gt 0) { ($leaks | ForEach-Object { $_.Extent.StartLineNumber }) -join ', ' } else { 'none' }
  Assert-True ($leaks.Count -eq 0) "Unguarded WaitForExit(timeout) leaks a bool at line(s): $leakLines."

  Write-Host 'PASS: scalar shutdown count, process termination, root-cause-first logging, cleanup-fault isolation, and no WaitForExit pipeline leaks.'
}
finally {
  foreach ($process in $processes) {
    if (-not $process.HasExited) { try { $process.Kill() } catch { } }
    $process.Dispose()
  }
  if ($script:LogMutex) { $script:LogMutex.Dispose() }
  if (Test-Path -LiteralPath $tempLog) { Remove-Item -LiteralPath $tempLog }
}
