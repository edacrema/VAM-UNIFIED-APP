# Packaging MFI — runbook locale

Solo copie isolate, immagini locali e IaC statica. Nessun provisioning,
deployment, task reale o pubblicazione di immagini. Il riferimento VAM
rimane in sola lettura. Usare una directory QA nuova a ogni esecuzione.

## Overlay e ambiente

Comandi PowerShell dalla radice HITL, con Python 3.12 e uv 0.10.7:

```powershell
$vamReference = 'C:\path\to\read-only-VAM'
$hitlRevision = (git rev-parse HEAD).Trim()
$packagingRun = 'qa/session-07/reproduction-01'
python scripts/build_vam_overlay.py --hitl-repository . --hitl-commit $hitlRevision --vam-repository $vamReference --output "$packagingRun/overlay"
python scripts/build_vam_overlay.py --hitl-repository . --hitl-commit $hitlRevision --vam-repository $vamReference --output "$packagingRun/overlay" --verify
$env:UV_CACHE_DIR = "$PWD/$packagingRun/uv-cache"
$env:UV_PROJECT_ENVIRONMENT = "$PWD/$packagingRun/runtime"
uv sync --project deploy/mfi-hitl/integration --frozen --python 3.12
& "$packagingRun/runtime/Scripts/python.exe" scripts/check_packaging_locks.py --run-root "$packagingRun/locks"
```

Lo strumento fissa il commit VAM nella policy, richiede SHA HITL completo
discendente dalla fase 6 e produce baseline, assembled e manifest.
Collisioni, drift e destinazioni non consentite fanno fallire il gate.

## Immagini e gate Linux

```powershell
python scripts/build_packaging_context.py --repository . --commit $hitlRevision --output "$packagingRun/standalone-context"
python scripts/build_packaging_context.py --repository . --commit $hitlRevision --overlay "$packagingRun/overlay" --output "$packagingRun/vam-context"
python scripts/build_container_harness.py --output "$packagingRun/harness"
python scripts/check_packaging_containers.py --standalone-context "$packagingRun/standalone-context" --vam-context "$packagingRun/vam-context" --harness "$packagingRun/harness" --run-root "$packagingRun/containers"
```

Il gate costruisce entrambe le immagini, verifica UID, SDK, asset,
renderer e configurazione fail-closed; prova i segnali e avvia PostgreSQL
effimero su rete interna, senza porte pubblicate. Monta soltanto helper
di test e risultati: app proviene dall'immagine. Esegue host, workflow,
recovery e linux_shutdown attraverso i builder produttivi.

Il cleanup rimuove soltanto gli ID container/rete creati dalla prova.
Ogni ID viene registrato prima dell'avvio, anche per cleanup dopo timeout.
I database SQLite dei trasporti sintetici e i file temporanei delle suite
rimangono nel filesystem Linux; le ricevute sono copiate fuori dopo l'uscita.
Per verificare anche il restart dell'entrypoint Docker reale, senza rete:

```powershell
$packagingResult = Get-Content -Raw "$packagingRun/containers/results.json" | ConvertFrom-Json
python scripts/check_packaging_restart.py --image $packagingResult.images.vam.id --run-root "$packagingRun/restart"
```

Immagini e ricevute restano. Se i pool Docker automatici sono esauriti,
ispezionare le reti e passare `--network-subnet` con una subnet privata
/24 libera. Il runner verifica le sovrapposizioni. In questa sessione:
10.213.200.0/24. Non fare prune o riconfigurare il daemon.

## Prove native

Fornire `MFI_TEST_POSTGRES_DSN` verso un cluster sintetico posseduto dalla
prova. Mai due suite PG pesanti contemporaneamente sullo stesso cluster.
Price Cache richiede `TEST_POSTGRES_DATABASE_URL` verso un DB dedicato.

```powershell
& "$packagingRun/runtime/Scripts/python.exe" scripts/check_packaging.py host --tree "$packagingRun/overlay/assembled" --run-root "$packagingRun/host"
& "$packagingRun/runtime/Scripts/python.exe" scripts/check_packaging.py workflow --tree "$packagingRun/overlay/assembled" --run-root "$packagingRun/workflow"
& "$packagingRun/runtime/Scripts/python.exe" scripts/check_packaging.py recovery --tree "$packagingRun/overlay/assembled" --run-root "$packagingRun/recovery"
& "$packagingRun/runtime/Scripts/python.exe" scripts/check_packaging.py integrity --tree "$packagingRun/overlay/assembled" --vam-repository $vamReference --run-root "$packagingRun/integrity"
& "$packagingRun/runtime/Scripts/python.exe" scripts/check_vam.py --tree "$packagingRun/overlay/baseline" --run-root "$packagingRun/vam-baseline"
python scripts/prepare_vam_tests.py --tree "$packagingRun/overlay/assembled" --baseline-provenance "$packagingRun/vam-baseline/provenance.json" --output "$packagingRun/vam-test-view"
& "$packagingRun/runtime/Scripts/python.exe" scripts/check_vam.py --tree "$packagingRun/vam-test-view" --run-root "$packagingRun/vam-preserved"
```

Ulteriori gate: runtime e preserved per credenziali e test misti VAM;
linux_shutdown solo Linux. I prerequisiti mancanti restituiscono
blocked_prerequisite. Il runner disabilita dotenv e registra provenienza.
Le esclusioni legacy sono specifiche per node ID, con prova sostitutiva.
Il noto fallimento del manifest Market Monitor resta visibile.

## Migrazione e restore

Ruoli immagine: api, vam-api, worker, reconciler, migrate, preflight.
`runtime.env.example` e `runtime-contract.json` dichiarano configurazione
e budget. Solo migrate usa l'owner `MFI_MIGRATION_DSN`; runtime e
preflight usano `MFI_POSTGRES_DSN` senza DDL. Le repliche non migrano.

Il gate restore richiede `MFI_PHASE6_BASELINE` e `MFI_TEST_PG_BIN`.
La baseline deve provenire dal codice esatto della fase 6 tramite
create_packaging_baseline.py. check_packaging_restore.py riceve sorgente,
bundle e target espliciti. repeat_packaging_restores.py ripete gli otto
verificatori storici su un target Git isolato. Dump e bundle restano QA.

## IaC statica

Terraform 1.9.8, Google provider 6.49.3. Preparare TF_DATA_DIR locale con
init -backend=false; nessuna credenziale o progetto personale.

```powershell
python scripts/check_packaging_iac.py --terraform 'C:\path\terraform.exe' --data-dir "$packagingRun/terraform-data" --run-root "$packagingRun/iac"
```

Il gate esegue fmt, validate e test con provider mock, credenziali rimosse
e proxy verso loopback chiuso. Non esegue plan/refresh remoto, apply,
import o accesso allo state remoto. Progetto, risorse esistenti, secret
version, sei identità, origin e timeout API devono essere espliciti.
Scheduler parte paused. Il modulo non crea SQL/bucket né abilita API.
Validazione statica non dimostra IAM, rete, quote o deployment.

## Rollback

Rigenerare un nuovo albero dalla baseline immutata. Non sostituire o
cancellare il riferimento VAM. Il futuro rollback operativo richiede
drain del dispatch e verifica delle operazioni persistite: non implica
retrocedere DB, cancellare outbox/checkpoint o oggetti GCS. Accettazione
cloud in fase 8; cutover operativo VAM separato in fase 9.
