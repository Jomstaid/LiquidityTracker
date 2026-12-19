$t = Get-ScheduledTask -TaskName 'EmyaLiquidityTracker'
$set = $t.Settings
$set.ExecutionTimeLimit = 'PT0S'
$set.DisallowStartIfOnBatteries = $false
$set.StopIfGoingOnBatteries = $false
$set.RestartCount = 3
$set.RestartInterval = 'PT1M'
$set.Enabled = $true
Set-ScheduledTask -TaskName 'EmyaLiquidityTracker' -Settings $set | Out-Null
(Get-ScheduledTask -TaskName 'EmyaLiquidityTracker').Settings | Select-Object ExecutionTimeLimit,DisallowStartIfOnBatteries,StopIfGoingOnBatteries,RestartCount | Format-List
