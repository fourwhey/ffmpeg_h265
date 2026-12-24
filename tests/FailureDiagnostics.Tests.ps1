$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$scriptPath = Join-Path $PSScriptRoot '..\ffmpeg_h265.ps1'
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($scriptPath, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count) { throw ($parseErrors.Message -join "`n") }

# Load only the diagnostics and scheduler functions; never run library processing.
foreach ($name in @('LogLevel', 'OutputTarget', 'Write-ParallelLog', 'Read-FFmpegFailureDetails', 'Update-ProgressState')) {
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

function New-StderrTask {
  param([string]$Text)
  return [System.Threading.Tasks.Task]::FromResult[string]($Text)
}

function New-ExitedProcess {
  param([int]$ExitCode)
  $process = [System.Diagnostics.Process]::new()
  $process.StartInfo.FileName = (Get-Process -Id $PID).Path
  $process.StartInfo.UseShellExecute = $false
  $process.StartInfo.CreateNoWindow = $true
  $process.StartInfo.RedirectStandardError = $true
  $process.StartInfo.RedirectStandardOutput = $true
  foreach ($argument in @('-NoProfile', '-Command', "[Console]::Error.WriteLine('ffmpeg stats and -progress period set to 0.25.'); [Console]::Error.WriteLine('Encoder initialization failed'); exit $ExitCode")) {
    $process.StartInfo.ArgumentList.Add($argument)
  }
  $null = $process.Start()
  $stderrTask = $process.StandardError.ReadToEndAsync()
  $stdoutTask = $process.StandardOutput.ReadToEndAsync()
  $process.WaitForExit()
  $null = $stdoutTask.GetAwaiter().GetResult()
  return @{ Process = $process; StderrTask = $stderrTask }
}

$tempLog = Join-Path ([System.IO.Path]::GetTempPath()) "ffmpeg_failure_test_$([guid]::NewGuid().ToString('N')).log"
$script:LogEnabled = $true
$script:LogMutex = $null
$script:LogMutexName = "ffmpeg_failure_test_$([guid]::NewGuid().ToString('N'))"
$script:logFilePath = $tempLog
$script:ffmpeg_exe = 'ffmpeg'
$script:HWProfile = @{ Name = 'nvenc' }
$LogVerbose = $false
$processes = [System.Collections.Generic.List[System.Diagnostics.Process]]::new()

try {
  $stderr = "ffmpeg stats and -progress period set to 0.25.`r`n`r`n" +
    ((1..12 | ForEach-Object { "diagnostic $_" }) -join "`n") + "`rEncoder initialization failed`nConversion failed!`n"
  $summary = Read-FFmpegFailureDetails -StderrTask (New-StderrTask $stderr) -Command 'ffmpeg -i "input with spaces.mkv" output.mkv' -JobId 1
  Assert-True ($summary -like '*Encoder initialization failed*Conversion failed!') 'Summary must retain the actual error, not just the informational first line.'
  Assert-True (($summary -split ' \| ').Count -eq 8) 'Summary must contain exactly eight nonblank lines for long stderr.'
  Assert-True ($summary.StartsWith('diagnostic 7 | ')) 'Diagnostic tail boundary is incorrect.'
  $log = Get-Content -LiteralPath $tempLog -Raw
  Assert-True ($log.Contains('Failed command: ffmpeg -i "input with spaces.mkv" output.mkv')) 'Failed command must be logged without verbose mode.'
  Assert-True ($log.Contains('[ERROR] [Job-1] ffmpeg stderr: diagnostic 1')) 'Full stderr must retain lines outside the summary.'
  Assert-True ($log.Contains('ffmpeg stderr: Conversion failed!')) 'Final stderr line must be logged.'

  foreach ($task in @($null, (New-StderrTask " `r`n`t"))) {
    $summary = Read-FFmpegFailureDetails -StderrTask $task -Command 'ffmpeg empty' -JobId 2
    Assert-True ($summary -eq 'No ffmpeg stderr was captured.') 'Missing/empty stderr must be explicit.'
  }

  $faulted = [System.Threading.Tasks.Task]::FromException[string]([System.IO.IOException]::new('stderr read test failure'))
  $summary = Read-FFmpegFailureDetails -StderrTask $faulted -Command 'ffmpeg faulted' -JobId 3
  Assert-True ($summary -like '*Unable to read ffmpeg stderr:*stderr read test failure*') 'Read failures must not be silently discarded.'

  foreach ($exitCode in @(40, 0)) {
    $child = New-ExitedProcess -ExitCode $exitCode
    $processes.Add($child.Process)
    $job = [pscustomobject]@{
      Id = 4; State = 'Running'; Process = $child.Process; ProgressScratch = @{}
      ProgressReadTask = $null; ProgressDumpWriter = $null; StderrTask = $child.StderrTask
      Item = [pscustomobject]@{ Name = 'synthetic.mkv'; FullName = 'synthetic.mkv' }
      ExitCode = $null; Ended = $null; Status = ''; Error = ''; Percent = 0
    }
    Update-ProgressState -StateTable @{ 4 = $job }
    if ($exitCode -ne 0) {
      Assert-True ($job.State -eq 'Failed' -and $job.ExitCode -eq 40) 'Failed child must keep its exit code.'
      Assert-True ($job.Error -like '*Encoder initialization failed*') 'Scheduler must retain the diagnostic tail.'
      Assert-True ($null -eq $job.StderrTask) 'Consumed failed stderr task must be released.'
      $sync = @{ 4 = $job }
      $finalSummary = $ast.Find({
        param($candidate)
        $candidate -is [System.Management.Automation.Language.ForEachStatementAst] -and
        $candidate.Extent.Text -like '*Failed item:*'
      }, $true)
      $console = & ([scriptblock]::Create($finalSummary.Extent.Text)) 6>&1 | Out-String
      Assert-True ($console -like '*Failed item: synthetic.mkv*ErrorDetails:*Encoder initialization failed*') 'Final console summary must repeat diagnostics after progress closes.'
    }
    else {
      Assert-True ($job.State -eq 'Completed' -and $job.Percent -eq 100) 'Successful jobs must retain their existing behavior.'
    }
  }

  $child = New-ExitedProcess -ExitCode 40
  $processes.Add($child.Process)
  $job = [pscustomobject]@{
    State = 'Testing'; TestProcess = $child.Process; TestStderrTask = $child.StderrTask
    TestArgs = '-preflight'; TestAttempt = 1; TestMaxAttempts = 1; TestFallbackSteps = @()
    ExitCode = $null; Status = ''; Error = ''
  }
  Update-ProgressState -StateTable @{ 5 = $job }
  Assert-True ($job.State -eq 'Failed' -and $job.ExitCode -eq 40) 'Exhausted preflight must retain its exit code.'
  Assert-True ($job.Error -like '*after 1 attempts*Encoder initialization failed*') 'Exhausted preflight must retain diagnostics.'
  $log = Get-Content -LiteralPath $tempLog -Raw
  Assert-True ($log.Contains('[WARNING] [Job-5] ffmpeg stderr: Encoder initialization failed')) 'Preflight stderr must be logged at warning level.'

  $job.State = 'Testing'
  $job.TestProcess = $child.Process
  $job.TestStderrTask = New-StderrTask 'Retryable encoder failure'
  $job.TestMaxAttempts = 2
  $job.TestFallbackSteps = @({ param($arguments) "$arguments -fallback" })
  $job | Add-Member -NotePropertyMembers @{ TestFullArgs = '-encode'; TestRetryAfter = [datetime]::MinValue }
  Update-ProgressState -StateTable @{ 5 = $job }
  Assert-True ($job.State -eq 'Testing' -and $job.TestAttempt -eq 2) 'Preflight failures with remaining fallbacks must still retry.'
  Assert-True ($job.TestArgs -eq '-preflight -fallback' -and $job.TestFullArgs -eq '-encode -fallback') 'Fallback must update both test and encode arguments.'

  $ffmpeg = [System.Diagnostics.Process]::new()
  $processes.Add($ffmpeg)
  $ffmpeg.StartInfo.FileName = (Get-Command ffmpeg -CommandType Application -ErrorAction Stop).Source
  $ffmpeg.StartInfo.Arguments = '-hide_banner -nostats -stats_period 0.25 -f lavfi -i color=size=16x16:rate=1 -frames:v 1 -c:v copilot_missing_encoder -f null -'
  $ffmpeg.StartInfo.UseShellExecute = $false
  $ffmpeg.StartInfo.CreateNoWindow = $true
  $ffmpeg.StartInfo.RedirectStandardError = $true
  $ffmpeg.StartInfo.RedirectStandardOutput = $true
  $null = $ffmpeg.Start()
  $stderrTask = $ffmpeg.StandardError.ReadToEndAsync()
  $stdoutTask = $ffmpeg.StandardOutput.ReadToEndAsync()
  $ffmpeg.WaitForExit()
  $null = $stdoutTask.GetAwaiter().GetResult()
  $actualStderr = $stderrTask.GetAwaiter().GetResult()
  Assert-True ($ffmpeg.ExitCode -ne 0 -and $actualStderr -like "*Unknown encoder 'copilot_missing_encoder'*") 'Synthetic FFmpeg input must fail for the intended reason.'
  $summary = Read-FFmpegFailureDetails -StderrTask $stderrTask -Command "$($ffmpeg.StartInfo.FileName) $($ffmpeg.StartInfo.Arguments)" -JobId 7
  Assert-True ($summary -like "*Unknown encoder 'copilot_missing_encoder'*") 'Real FFmpeg failure summary must include the actual error.'
  $log = Get-Content -LiteralPath $tempLog -Raw
  foreach ($line in ($actualStderr -split '\r\n|\n|\r' | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })) {
    Assert-True ($log.Contains("[Job-7] ffmpeg stderr: $line")) 'Every nonblank real FFmpeg stderr line must be logged.'
  }

  $script:LogEnabled = $false
  $oldLength = (Get-Item -LiteralPath $tempLog).Length
  $summary = Read-FFmpegFailureDetails -StderrTask (New-StderrTask 'Console-only failure') -Command 'ffmpeg console-only' -JobId 6
  Assert-True ($summary -eq 'Console-only failure') 'Disabled file logging must not lose console diagnostics.'
  Assert-True ((Get-Item -LiteralPath $tempLog).Length -eq $oldLength) 'Disabled logging must not write to the log.'

  Write-Host 'PASS: full stderr, bounded tails, empty/faulted reads, failed/successful child processes, final console summary, preflight failures/retries, real FFmpeg failure, and disabled file logging.'
}
finally {
  foreach ($process in $processes) { $process.Dispose() }
  if ($script:LogMutex) { $script:LogMutex.Dispose() }
  if (Test-Path -LiteralPath $tempLog) { Remove-Item -LiteralPath $tempLog }
}
