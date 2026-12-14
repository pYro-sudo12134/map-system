# Останавливаем прогон при ошибке HTTP или неожиданном результате.
$ErrorActionPreference='Stop'
$auth='http://localhost:8081/api/v1/auth'
$router='http://localhost:8091/api/v1'

# Отдельная учётная запись на каждый прогон. Роль ADMIN нужна для запуска синхронизации.
# Пароль генерируется в памяти, а JWT передаётся только в заголовке Authorization.
$user=@{username=('demo-'+[guid]::NewGuid().ToString('N').Substring(0,8));password=[guid]::NewGuid().ToString('N')}
$registration=@{username=$user.username;password=$user.password;role='ADMIN'}
$account=Invoke-RestMethod "$auth/register" -Method Post -ContentType 'application/json' -Body ($registration | ConvertTo-Json)
$login=Invoke-RestMethod "$auth/login" -Method Post -ContentType 'application/json' -Body ($user | ConvertTo-Json)
"Login: $($login.username) $($login.role)"
$headers=@{Authorization="Bearer $($login.accessToken)"}

# Ставим синхронизацию Neo4j → OpenSearch в очередь. Ответ подтверждает приём задания.
# Если индексация ещё идёт, проверьте её по командам из README.md.
Invoke-RestMethod "$router/admin/sync/full" -Method Post -Headers $headers | ConvertTo-Json -Compress

# Первый запрос проверяет поиск пути по графу, второй проверяет геопоиск по индексу.
# Роутер сразу выдаёт request_id. Сохраняем его, чтобы сопоставить ответ с запросом.
$queries=@('how to get from station to airport', 'routes near city center within 3 km')
$submitted=@{}
foreach($query in $queries) {
 $job=Invoke-RestMethod "$router/route" -Method Post -Headers $headers -ContentType 'application/json' -Body (@{text=$query;language='en'} | ConvertTo-Json)
 Write-Host "$query => $($job.request_id)"
 $submitted[$job.request_id]=$query
}
$ids=@($submitted.Keys)

# Опрашиваем API каждые три секунды, пока воркеры обрабатывают задания.
# Завершённые запросы убираем из списка ожидания.
for($i=0;$i -lt 35 -and $ids.Count -gt 0;$i++){
 $pending=@()
 foreach($id in $ids){
  try {$result=Invoke-RestMethod "$router/result/$id" -Headers $headers}
  catch {if([int]$_.Exception.Response.StatusCode -eq 404){$pending+=$id;continue};throw}
  if($result.status -eq 'pending'){
   $pending+=$id
   continue
  }
  $result | ConvertTo-Json -Depth 12 -Compress
  if($result.status -ne 'completed'){
   throw "Request failed: $($submitted[$id])"
  }
  # Проверяем содержимое ответа. Одного статуса completed недостаточно.
  if($submitted[$id] -eq $queries[0]){
   $record = $result.result[0]
   $pathIndex = [array]::IndexOf($record.Keys, 'path')
   $distanceIndex = [array]::IndexOf($record.Keys, 'total_distance')
   if($pathIndex -lt 0 -or $distanceIndex -lt 0){
    throw 'Expected path and total_distance in the route'
   }
   if(($record.Values[$pathIndex] -join ' -> ') -ne 'station -> city center -> airport' -or
      [math]::Abs([double]$record.Values[$distanceIndex] - 40.4) -gt 0.000001){
    throw 'Expected station -> city center -> airport with total distance 40.4'
   }
  }
  if($submitted[$id] -eq $queries[1] -and $result.result.hits.hits._id -notcontains 'demo-fuel'){
   throw 'Expected Demo Fuel in the proximity results'
  }
 }
 $ids=$pending
 if($ids.Count -gt 0){Start-Sleep -Seconds 3}
}
if($ids.Count -gt 0){Write-Host "Still pending: $ids"; exit 2}
