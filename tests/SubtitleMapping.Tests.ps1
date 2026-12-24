$ErrorActionPreference = 'Stop'
# The script under test runs without StrictMode and relies on ffprobe JSON objects that legitimately
# omit properties (codec_name is absent for unidentified codecs). Match that runtime exactly.
Set-StrictMode -Off

$scriptPath = Join-Path $PSScriptRoot '..\ffmpeg_h265.ps1'
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($scriptPath, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count) { throw ($parseErrors.Message -join "`n") }

# Load only the stream-mapping functions; never run library processing.
foreach ($name in @(
    'Test-UndesiredDefaultStream',
    'Test-UnmappableSubtitleStream',
    'Get-SubtitleRecoveryPlan',
    'Get-LanguageMapPlan',
    'Get-PreferredMappedDefaultIndex',
    'Get-EncodeAnalysis')) {
  $node = $ast.Find({
      param($candidate)
      $candidate -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $candidate.Name -eq $name
    }, $true)
  if (-not $node) { throw "Missing definition: $name" }
  . ([scriptblock]::Create($node.Extent.Text))
}

# Stubs for collaborators that are irrelevant to subtitle mapping.
$script:LoggedWarnings = New-Object System.Collections.Generic.List[string]
function Write-ParallelLog {
  param([string]$Message, [string]$Level = 'Info', [string]$Target = 'Both', [int]$JobId = 0)
  if ($Level -eq 'Warning') { [void]$script:LoggedWarnings.Add($Message) }
}
function Get-ScaleArgumentFromProbe { param($ResizeValue, $RetainAspectValue, $ForceResizeValue, $ForceConvertValue, $CanScaleUpValue, $CanScaleDownValue, $PrimaryVideoStream) return '' }

$AudioLang = @('eng')
$SubLang = @('eng')
$UnmappableSubtitleAction = 'Recover'
$script:UnmappableSubtitleDecoder = 'subrip'
$ResizeResolution = ''
$RetainAspect = $false
$ForceResize = $false
$ForceConvert = $true
$CanScaleUp = $false
$CanScaleDown = $false

function Assert-True {
  param([bool]$Condition, [string]$Message)
  if (-not $Condition) { throw $Message }
}

function New-SubStream {
  param([int]$Index, [string]$CodecName, [string]$Language = 'eng', [int]$Default = 0, [string]$Title = '')
  $stream = [ordered]@{
    index      = $Index
    codec_type = 'subtitle'
    tags       = [PSCustomObject]@{ language = $Language; title = $Title }
    disposition = [PSCustomObject]@{ default = $Default; forced = 0; hearing_impaired = 0; visual_impaired = 0; comment = 0 }
  }
  # ffprobe omits codec_name entirely for codecs it cannot identify.
  if (-not [string]::IsNullOrWhiteSpace($CodecName)) { $stream['codec_name'] = $CodecName }
  return [PSCustomObject]$stream
}

function New-Probe {
  param([object[]]$SubStreams)
  $streams = @(
    [PSCustomObject]@{ index = 0; codec_type = 'video'; codec_name = 'h264'; width = 1920; height = 1080 }
    [PSCustomObject]@{ index = 1; codec_type = 'audio'; codec_name = 'aac'; tags = [PSCustomObject]@{ language = 'eng'; title = '' }; disposition = [PSCustomObject]@{ default = 1; forced = 0; hearing_impaired = 0; visual_impaired = 0; comment = 0 } }
  ) + @($SubStreams)
  return [PSCustomObject]@{ streams = $streams }
}

$failures = 0
function Invoke-Case {
  param([string]$Name, [scriptblock]$Body)
  $script:LoggedWarnings.Clear()
  try {
    & $Body
    Write-Host "PASS: $Name" -ForegroundColor Green
  }
  catch {
    Write-Host "FAIL: $Name -> $($_.Exception.Message)" -ForegroundColor Red
    $script:failures++
  }
}

Invoke-Case 'Test-UnmappableSubtitleStream flags missing, none and unknown codec names' {
  Assert-True (Test-UnmappableSubtitleStream -Stream (New-SubStream -Index 2 -CodecName '')) 'Missing codec_name should be unmappable'
  Assert-True (Test-UnmappableSubtitleStream -Stream (New-SubStream -Index 2 -CodecName 'none')) "codec_name 'none' should be unmappable"
  Assert-True (Test-UnmappableSubtitleStream -Stream (New-SubStream -Index 2 -CodecName 'unknown')) "codec_name 'unknown' should be unmappable"
  Assert-True (Test-UnmappableSubtitleStream -Stream $null) 'Null stream should be unmappable'
  Assert-True (-not (Test-UnmappableSubtitleStream -Stream (New-SubStream -Index 2 -CodecName 'subrip'))) 'subrip should be mappable'
}

# --- Recover mode (default): keep the stream, force a decoder that can parse it ---

Invoke-Case 'Recover mode forces an input decoder on the unidentified stream and keeps it mapped' {
  $script:UnmappableSubtitleAction = 'Recover'
  $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams @((New-SubStream -Index 2 -CodecName ''))) -JobId 1
  Assert-True ($analysis.SubInputArgs -eq '-c:s:0 subrip') "Expected input decoder override, got '$($analysis.SubInputArgs)'"
  Assert-True ($analysis.SubMap -notmatch '-map -0:') "Recovered streams must not be negatively mapped, got '$($analysis.SubMap)'"
  Assert-True ($analysis.SubMap -eq '-map 0:s:m:language:eng') "Unexpected SubMap '$($analysis.SubMap)'"
  Assert-True ($script:LoggedWarnings.Count -eq 1 -and $script:LoggedWarnings[0] -match 'Recovering 1 subtitle stream') 'Expected a recovery warning'
}

Invoke-Case 'Recover mode uses the subtitle ordinal, not the absolute stream index' {
  $script:UnmappableSubtitleAction = 'Recover'
  $subs = @(
    (New-SubStream -Index 2 -CodecName 'subrip')
    (New-SubStream -Index 3 -CodecName '')
    (New-SubStream -Index 4 -CodecName '')
  )
  $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams $subs) -JobId 1
  # Streams 3 and 4 are subtitle ordinals 1 and 2.
  Assert-True ($analysis.SubInputArgs -eq '-c:s:1 subrip -c:s:2 subrip') "Unexpected SubInputArgs '$($analysis.SubInputArgs)'"
}

Invoke-Case 'Recover mode keeps every subtitle stream for disposition purposes' {
  $script:UnmappableSubtitleAction = 'Recover'
  $subs = @(
    (New-SubStream -Index 2 -CodecName '')
    (New-SubStream -Index 3 -CodecName 'subrip')
  )
  $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams $subs) -JobId 1
  Assert-True ($analysis.SubDisp -eq '-disposition:s 0 -disposition:s:0 default') "Unexpected SubDisp '$($analysis.SubDisp)'"
}

# --- Exclude mode: drop the stream entirely ---

Invoke-Case 'Exclude mode negatively maps the stream after the positive selector' {
  $script:UnmappableSubtitleAction = 'Exclude'
  $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams @((New-SubStream -Index 2 -CodecName ''))) -JobId 1
  Assert-True ([string]::IsNullOrEmpty($analysis.SubInputArgs)) "Exclude mode must not emit decoder overrides, got '$($analysis.SubInputArgs)'"
  Assert-True ($analysis.SubMap -match '-map -0:2') "Expected negative map for stream 2, got '$($analysis.SubMap)'"
  $positive = $analysis.SubMap.IndexOf('-map 0:s')
  $negative = $analysis.SubMap.IndexOf('-map -0:2')
  Assert-True ($positive -ge 0 -and $negative -gt $positive) "Negative map must follow the positive selector, got '$($analysis.SubMap)'"
  Assert-True ($script:LoggedWarnings.Count -eq 1 -and $script:LoggedWarnings[0] -match 'Excluding 1 subtitle stream') 'Expected an exclusion warning'
}

Invoke-Case 'Exclude mode computes disposition indices on the kept subtitle set' {
  $script:UnmappableSubtitleAction = 'Exclude'
  $subs = @(
    (New-SubStream -Index 2 -CodecName '')
    (New-SubStream -Index 3 -CodecName 'subrip')
    (New-SubStream -Index 4 -CodecName 'subrip')
  )
  $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams $subs) -JobId 1
  Assert-True ($analysis.SubMap -match '-map -0:2') "Expected negative map for stream 2, got '$($analysis.SubMap)'"
  Assert-True ($analysis.SubMap -notmatch '-map -0:3' -and $analysis.SubMap -notmatch '-map -0:4') 'Only the unidentified stream should be excluded'
  # Streams 3 and 4 become output subtitle 0 and 1; the first non-undesired one must be the default.
  Assert-True ($analysis.SubDisp -eq '-disposition:s 0 -disposition:s:0 default') "Unexpected SubDisp '$($analysis.SubDisp)'"
}

Invoke-Case 'Exclude mode skips commentary when choosing the default on the kept set' {
  $script:UnmappableSubtitleAction = 'Exclude'
  $subs = @(
    (New-SubStream -Index 2 -CodecName '')
    (New-SubStream -Index 3 -CodecName 'subrip' -Title 'Commentary')
    (New-SubStream -Index 4 -CodecName 'subrip')
  )
  $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams $subs) -JobId 1
  Assert-True ($analysis.SubDisp -eq '-disposition:s 0 -disposition:s:1 default') "Unexpected SubDisp '$($analysis.SubDisp)'"
}

Invoke-Case 'Exclude mode still removes the stream when all subtitles are unidentified' {
  $script:UnmappableSubtitleAction = 'Exclude'
  $subs = @(
    (New-SubStream -Index 2 -CodecName '' -Language 'eng')
    (New-SubStream -Index 3 -CodecName '' -Language 'fre')
  )
  $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams $subs) -JobId 1
  Assert-True ($analysis.SubMap -match '-map -0:2') "Expected negative map for stream 2, got '$($analysis.SubMap)'"
  Assert-True ($analysis.SubMap -match '-map -0:3') "Expected negative map for stream 3, got '$($analysis.SubMap)'"
  Assert-True ($analysis.SubDisp -eq '') "No subtitle disposition expected, got '$($analysis.SubDisp)'"
}

# --- Shared behavior ---

Invoke-Case 'Normal subtitle streams are untouched in both modes' {
  foreach ($mode in @('Recover', 'Exclude')) {
    $script:UnmappableSubtitleAction = $mode
    $script:LoggedWarnings.Clear()
    $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams @((New-SubStream -Index 2 -CodecName 'subrip'))) -JobId 1
    Assert-True ($analysis.SubMap -eq '-map 0:s:m:language:eng') "[$mode] Unexpected SubMap '$($analysis.SubMap)'"
    Assert-True ($analysis.SubMap -notmatch '-map -0:') "[$mode] No negative map expected"
    Assert-True ([string]::IsNullOrEmpty($analysis.SubInputArgs)) "[$mode] No decoder override expected"
    Assert-True ($script:LoggedWarnings.Count -eq 0) "[$mode] No warning expected"
  }
}

Invoke-Case 'Files without subtitle streams are unaffected in both modes' {
  foreach ($mode in @('Recover', 'Exclude')) {
    $script:UnmappableSubtitleAction = $mode
    $script:LoggedWarnings.Clear()
    $analysis = Get-EncodeAnalysis -Probe (New-Probe -SubStreams @()) -JobId 1
    Assert-True ($analysis.SubMap -eq '-map 0:s?') "[$mode] Unexpected SubMap '$($analysis.SubMap)'"
    Assert-True ([string]::IsNullOrEmpty($analysis.SubInputArgs)) "[$mode] No decoder override expected"
    Assert-True ($script:LoggedWarnings.Count -eq 0) "[$mode] No warning expected"
  }
}

if ($failures -gt 0) {
  Write-Host "$failures test(s) failed." -ForegroundColor Red
  exit 1
}
Write-Host 'All subtitle mapping tests passed.' -ForegroundColor Green
