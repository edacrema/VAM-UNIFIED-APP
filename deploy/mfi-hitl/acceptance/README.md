# Preparazione offline dell’accettazione — fase 8

**Nessuna autorizzazione cloud.** Il pacchetto contiene parametri mancanti,
risorse/IAM proposti, schede di prova, strumenti offline e un runbook futuro.
Non contiene un deploy script o una pipeline. Scheduler resta sospeso.

- [Decisioni](../../../docs/refactoring/session-08-access-decisions.md): 19 voci
  con decisioni correnti, parziali e mancanti; nessun account personale scelto.
- `parameters.shared-test.json`: scelte dell’utente, incluso spazio pubblico
  condiviso e nuova istanza SQL dedicata. Le voci parziali restano incomplete.
- `parameters.example.json`: tutti i 33 input Terraform, intenzionalmente `null`.
  Non è un file `.tfvars` applicabile. Copia e compila soltanto riferimenti non segreti
  dopo decisioni esplicite; conserva il collegamento all’approvazione esterna.
- `resource-plan.json`: tutti i 16 indirizzi di risorsa del modulo, istanze,
  grant e motivazioni; 28 risorse più N invoker API sotto le ipotesi dichiarate.
  L’utente ha identificato un’istanza Price Cache operativa, esclusa dal riuso MFI.
  Il manifest corrente descrive le scelte; gli identificativi effettivi dei
  prerequisiti esterni al modulo restano da compilare, senza creazione implicita.
- `test-matrix.json`: 29 prove; ogni riga dichiara ambiente, identità, risorse,
  dati, effetti/costi, procedura, evidenza, successo, stop e conservazione.
- [Runbook](../../../docs/refactoring/session-08-runbook.md): ordine futuro,
  IAM, evidenze, rollback e metodi di guasto supportati/ancora da definire.
- [Seguito condiviso](../../../docs/refactoring/session-08-shared-test.md): modalità
  semplice e istruzioni da eseguire solo dall’utente tramite Console.
- [Fonti](../../../docs/refactoring/session-08-platform-contracts.md): contratti
  ufficiali ricontrollati; nessuna osservazione della piattaforma reale.

Comandi consentiti ora, dalla radice HITL, Python 3.12.4. Gli output devono essere
nuovi; lo strumento rifiuta la sovrascrittura di evidenze precedenti.

```powershell
python scripts/cloud_readiness.py check --output qa/session-08/package-NEW/check.json
python scripts/cloud_readiness.py prepare --output qa/session-08/package-NEW/prepared.json
python scripts/cloud_readiness.py check --manifest deploy/mfi-hitl/acceptance/parameters.shared-test.json --output qa/session-08/package-NEW/shared-check.json
& backend/.venv/Scripts/python.exe scripts/check_cloud_readiness.py --run-root qa/session-08/tools-NEW
```

Il comando storico `source` richiede zero cambi produttivi dalla fase 7: rileva
quindi la nuova policy e non costituisce il gate di questo seguito. L’inventario
aggiornato elenca i cambi invece di dichiarare il codice invariato.

`check` verifica struttura, copertura dei parametri/risorse/prove e contratto
runtime. Con campi mancanti restituisce `status=passed` per l’integrità del
template e `configuration_status=blocked_prerequisite`. **Non verifica che una
configurazione compilata sia approvata o deployabile.** `prepare` produce la
stessa configurazione verificabile con risorse e schede, senza chiamare comandi
cloud, importare SDK o leggere ADC. `--live` viene sempre rifiutato con exit 2
e `not_run — user_deferred`, anche con un target esplicito. Non esiste un flag
che autorizzi cloud. La futura automazione live richiede lavoro e autorizzazione
specifici; le procedure manuali sono già predisposte nel runbook.

La raccolta seguente legge esclusivamente file locali selezionati dall’operatore:

```powershell
python scripts/cloud_readiness.py collect --input qa/session-08/RUN/observation.json --evidence-root qa/session-08/RUN/evidence --output qa/session-08/RUN/receipt.json
python scripts/cloud_readiness.py verify --input qa/session-08/RUN/receipt.json --evidence-root qa/session-08/RUN/evidence --output qa/session-08/RUN/verification.json
python scripts/cloud_readiness.py compare-docx --before qa/session-08/RUN/evidence/old.docx --after qa/session-08/RUN/evidence/regenerated.docx --output qa/session-08/RUN/docx-comparison.json
```

Partire da `observation.template.json`. I null obbligatori devono essere
sostituiti con osservazioni reali: il template non è una ricevuta valida.
Non inserire contenuti degli articoli, prompt, documenti, token, header,
chiavi, DSN o risposte grezze. Il collector applica allowlist dei campi e
rifiuta pattern sensibili noti, ma non è un classificatore universale di segreti:
la selezione/revisione umana prima della pubblicazione resta necessaria.
I file referenziati possono essere sensibili e rimangono QA privata; il collector
ne pubblica soltanto ID, percorso relativo, categoria, dimensione e SHA-256.
Usare nomi neutrali senza dati personali. Non committare dump, log o bundle.

La catena di eventi conserva l’ordine per osservatore. Timestamp di processi
diversi non stabiliscono automaticamente causalità; usare operation ID, stato
SQL e riferimenti alla stessa evidenza. La catena e gli hash rilevano drift,
non attestano l’origine, l’identità o la verità di osservazioni fornite dall’operatore.
`collect/verify` hanno scope `offline_evidence_integrity_only` e non dichiarano
mai l’accettazione cloud. Un’immagine locale non prova un digest remoto.
Un’attestazione di review deve provenire da un umano reale: lo strumento
richiede il riferimento e l’hash, senza certificare la firma dell’attestazione.

`compare-docx` confronta tutti i membri del pacchetto, ignorando solo metadati ZIP
e testo di `created`/`modified` in `docProps/core.xml`. Non normalizza prosa,
autore, stili, figure, relazioni, UUID o XML generico. Per export storici salvati
richiedere uguaglianza byte/hash, non soltanto questo confronto dei rigenerati.
