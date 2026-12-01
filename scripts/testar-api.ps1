param(
    [string]$TicketUrl = 'http://localhost:8081',
    [string]$TechnicalUrl = 'http://localhost:8082',
    [string]$FinancialUrl = 'http://localhost:8083',
    [string]$ConfigUrl = 'http://localhost:8888',
    [int]$TimeoutSeconds = 120
)
$ErrorActionPreference = 'Stop'
$TicketUrl = $TicketUrl.TrimEnd('/'); $TechnicalUrl = $TechnicalUrl.TrimEnd('/')
$FinancialUrl = $FinancialUrl.TrimEnd('/'); $ConfigUrl = $ConfigUrl.TrimEnd('/')

# Retorna @{ Status; Content; Location }. Nao lanca excecao em respostas HTTP de erro.
function Call([string]$method, [string]$url, $body = $null) {
    $a = @{ Method = $method; Uri = $url; UseBasicParsing = $true }
    if ($null -ne $body) { $a.ContentType = 'application/json'; $a.Body = ($body | ConvertTo-Json -Compress) }
    try { $r = Invoke-WebRequest @a }
    catch {
        $resp = $_.Exception.Response
        if (-not $resp) { return @{ Status = 0; Content = ''; Location = '' } }
        $content = ''
        try {
            $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
            $content = $sr.ReadToEnd(); $sr.Close()
        } catch { }
        return @{ Status = [int]$resp.StatusCode; Content = $content; Location = [string]$resp.Headers['Location'] }
    }
    return @{ Status = [int]$r.StatusCode; Content = $r.Content; Location = [string]$r.Headers['Location'] }
}
function Ok([string]$msg) { Write-Host "[OK]    $msg" -ForegroundColor Green }
function Fail([string]$msg) { throw $msg }
function Expect([string]$method, [string]$url, [int]$expected, $body = $null) {
    $r = Call $method $url $body
    if ($r.Status -ne $expected) { Fail "$method $url : esperado $expected, recebido $($r.Status) $($r.Content)" }
    Ok "$method $url => $expected"
    return $r
}
function ExpectError([string]$method, [string]$url, [int]$expected, $body = $null) {
    $r = Expect $method $url $expected $body
    $j = $r.Content | ConvertFrom-Json
    if (-not $j.mensagem) { Fail "$method $url : corpo de erro sem 'mensagem'" }
}
function WaitUntil([string]$what, [scriptblock]$cond) {
    $limit = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $limit) {
        try { if (& $cond) { Ok $what; return } } catch { }
        Start-Sleep -Seconds 2
    }
    Fail "Timeout aguardando: $what"
}

try {
    Write-Host '== 1. Health dos servicos =='
    $health = [ordered]@{ 'config-server' = $ConfigUrl; 'ticket-service' = $TicketUrl; 'technical-service' = $TechnicalUrl; 'financial-service' = $FinancialUrl }
    foreach ($n in $health.Keys) {
        $u = "$($health[$n])/actuator/health"
        WaitUntil "$n saudavel" { (Call 'GET' $u).Status -eq 200 }.GetNewClosure()
    }

    Write-Host '== 2. Abertura dos chamados =='
    $suffix = [guid]::NewGuid().ToString('N').Substring(0, 6)
    $tec = Expect 'POST' "$TicketUrl/api/chamados" 201 @{ nomeCliente = "Cliente Tecnico $suffix"; email = 'tecnico@example.com'; telefone = '11999990001'; categoria = 'TECNICO'; descricao = 'Sem conexao desde ontem' }
    $fin = Expect 'POST' "$TicketUrl/api/chamados" 201 @{ nomeCliente = "Cliente Financeiro $suffix"; email = 'fin@example.com'; telefone = '11999990002'; categoria = 'FINANCEIRO'; descricao = 'Cobranca em duplicidade' }
    $tecId = ($tec.Content | ConvertFrom-Json).id
    $finId = ($fin.Content | ConvertFrom-Json).id
    if (-not $tecId -or -not $finId) { Fail 'POST sem id na resposta' }
    if (-not $tec.Location -or $tec.Location -notmatch "/api/chamados/$tecId$") { Fail "Location tecnico invalido: '$($tec.Location)'" }
    if (-not $fin.Location -or $fin.Location -notmatch "/api/chamados/$finId$") { Fail "Location financeiro invalido: '$($fin.Location)'" }
    Ok "Chamados criados: TECNICO=$tecId FINANCEIRO=$finId (Location presente)"

    Write-Host '== 3. Chegada nos consumidores (Kafka) =='
    $tecUrl = "$TechnicalUrl/api/chamados/tecnico/$tecId"
    $finUrl = "$FinancialUrl/api/chamados/financeiro/$finId"
    WaitUntil 'chamado tecnico recebido no technical-service' { (Call 'GET' $tecUrl).Status -eq 200 }.GetNewClosure()
    WaitUntil 'chamado financeiro recebido no financial-service' { (Call 'GET' $finUrl).Status -eq 200 }.GetNewClosure()
    $t = (Call 'GET' $tecUrl).Content | ConvertFrom-Json
    if ($null -ne $t.tipoConexao -or $null -ne $t.necessitaVisita) { Fail 'Campos complementares tecnicos deveriam ser nulos' }
    if ($t.nomeCliente -ne "Cliente Tecnico $suffix") { Fail 'nomeCliente tecnico divergente' }
    $f = (Call 'GET' $finUrl).Content | ConvertFrom-Json
    if ($null -ne $f.numeroFatura -or $null -ne $f.valorFatura) { Fail 'Campos complementares financeiros deveriam ser nulos' }
    Ok 'Complementares nulos antes do PUT'

    Write-Host '== 4. Atualizacoes (PUT) =='
    $pt = Expect 'PUT' $tecUrl 200 @{ tipoConexao = 'FIBRA'; velocidadeContratada = 500; velocidadeInformada = 120; possuiSinal = $true; enderecoInstalacao = 'Rua das Flores, 100'; necessitaVisita = $true }
    $ptj = $pt.Content | ConvertFrom-Json
    if ($ptj.tipoConexao -ne 'FIBRA' -or $ptj.necessitaVisita -ne $true) { Fail 'PUT tecnico nao refletiu os dados' }
    $pf = Expect 'PUT' $finUrl 200 @{ numeroFatura = 'FAT-2026-001'; valorFatura = 199.90; dataVencimento = '2026-11-10'; dataPagamento = '2026-11-09'; formaPagamento = 'PIX' }
    $pfj = $pf.Content | ConvertFrom-Json
    if ($pfj.numeroFatura -ne 'FAT-2026-001' -or $pfj.formaPagamento -ne 'PIX') { Fail 'PUT financeiro nao refletiu os dados' }

    Write-Host '== 5. Fechamento e historico =='
    foreach ($id in @($tecId, $finId)) {
        $u = "$TicketUrl/api/chamados/$id"
        WaitUntil "chamado $id FECHADO no ticket-service" { ((Call 'GET' $u).Content | ConvertFrom-Json).status -eq 'FECHADO' }.GetNewClosure()
    }
    $h1 = (Expect 'GET' "$TicketUrl/api/chamados/$tecId/historico" 200).Content | ConvertFrom-Json
    $e1 = (@($h1) | ForEach-Object { $_.evento }) -join ','
    if ($e1 -ne 'ABERTO,ENCAMINHADO,RECEBIDO_TECNICO,ATUALIZADO_TECNICO,FECHADO') { Fail "Historico tecnico inesperado: $e1" }
    Ok "Historico tecnico: $e1"
    $h2 = (Expect 'GET' "$TicketUrl/api/chamados/$finId/historico" 200).Content | ConvertFrom-Json
    $e2 = (@($h2) | ForEach-Object { $_.evento }) -join ','
    if ($e2 -ne 'ABERTO,ENCAMINHADO,RECEBIDO_FINANCEIRO,ATUALIZADO_FINANCEIRO,FECHADO') { Fail "Historico financeiro inesperado: $e2" }
    Ok "Historico financeiro: $e2"

    Write-Host '== 6. Casos 400 e 404 =='
    ExpectError 'POST' "$TicketUrl/api/chamados" 400 @{}
    ExpectError 'GET' "$TicketUrl/api/chamados/abc" 400
    ExpectError 'GET' "$TicketUrl/api/chamados/999999999" 404
    ExpectError 'GET' "$TicketUrl/api/chamados/abc/historico" 400
    ExpectError 'GET' "$TicketUrl/api/chamados/999999999/historico" 404
    ExpectError 'GET' "$TechnicalUrl/api/chamados/tecnico/abc" 400
    ExpectError 'GET' "$TechnicalUrl/api/chamados/tecnico/999999999" 404
    ExpectError 'PUT' $tecUrl 400 @{ tipoConexao = 'INVALIDO' }
    ExpectError 'PUT' "$TechnicalUrl/api/chamados/tecnico/999999999" 404 @{ tipoConexao = 'FIBRA'; velocidadeContratada = 100; velocidadeInformada = 100; possuiSinal = $true; enderecoInstalacao = 'Rua A'; necessitaVisita = $false }
    ExpectError 'GET' "$FinancialUrl/api/chamados/financeiro/abc" 400
    ExpectError 'GET' "$FinancialUrl/api/chamados/financeiro/999999999" 404
    ExpectError 'PUT' $finUrl 400 @{ numeroFatura = 'X'; valorFatura = -1 }
    ExpectError 'PUT' "$FinancialUrl/api/chamados/financeiro/999999999" 404 @{ numeroFatura = 'FAT-1'; valorFatura = 10.5; dataVencimento = '2026-12-10' }

    Write-Host '== 7. Listagens =='
    $l1 = @((Expect 'GET' "$TicketUrl/api/chamados" 200).Content | ConvertFrom-Json)
    if (-not ($l1 | Where-Object { $_.id -eq $tecId })) { Fail 'Chamado tecnico ausente na listagem do ticket-service' }
    if (-not ($l1 | Where-Object { $_.id -eq $finId })) { Fail 'Chamado financeiro ausente na listagem do ticket-service' }
    $l2 = @((Expect 'GET' "$TechnicalUrl/api/chamados/tecnico" 200).Content | ConvertFrom-Json)
    if (-not ($l2 | Where-Object { $_.id -eq $tecId })) { Fail 'Chamado ausente na listagem tecnica' }
    $l3 = @((Expect 'GET' "$FinancialUrl/api/chamados/financeiro" 200).Content | ConvertFrom-Json)
    if (-not ($l3 | Where-Object { $_.id -eq $finId })) { Fail 'Chamado ausente na listagem financeira' }

    Write-Host ''
    Write-Host 'Roteiro concluido com sucesso.' -ForegroundColor Green
    exit 0
}
catch {
    Write-Host "[FALHA] $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
