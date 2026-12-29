# 🔔 キオクシア引け打法（kioxia_close.py・紙・発注なし）の Windows タスクを登録する
# 実行: powershell -ExecutionPolicy Bypass -File _register_kioxia_close_task.ps1
$py = "C:\Users\星野\AppData\Local\Python\pythoncore-3.14-64\python.exe"
$root = "C:\Users\星野\Documents\my-first-project"
$days = @("Monday","Tuesday","Wednesday","Thursday")
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit (New-TimeSpan -Minutes 30) -StartWhenAvailable

$arg = "/c `"`"$py`" -X utf8 `"$root\kioxia_close.py`" --run >> `"$root\live_flow\kioxia_close.log`" 2>&1`""
$act = New-ScheduledTaskAction -Execute "cmd.exe" -Argument $arg -WorkingDirectory $root
$trg = New-ScheduledTaskTrigger -Weekly -DaysOfWeek $days -At 15:13
Register-ScheduledTask -TaskName "KioxiaCloseRun" -Action $act -Trigger $trg -Settings $settings -Description "🔔 キオクシア引け打法 15:15/15:31 通知（紙・発注なし）" -Force | Out-Null
Write-Host "登録しました: KioxiaCloseRun（月〜木 15:13）"
