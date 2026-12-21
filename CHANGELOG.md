# Changelog

All notable changes to ehio are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- No unreleased changes yet.

## [0.16.0] - 2026-12-21

### Added

- **`--prefer-local` for `ehio binning --input` and `ehio quantifying --input`** writes the local copy of the preprocessed reads (`<EHI_PPR_OUTPUT_BASE>/<batch>/preprocessing/final/<name>`) in place of its ERDA URL when the file is a regular, non-empty, settled (older than `PREFER_LOCAL_MIN_AGE_MIN`, default 10) file inside the output base and, for `.gz`, passes a gzip test; otherwise the URL is kept. Off by default: set `PREFER_LOCAL_INPUTS: 'true'` (`PREFER_LOCAL_GZIP_CHECK` toggles the gzip test), or use `--prefer-local` / `--no-prefer-local`, which override the config. Each file is logged to stderr and `ehio scanning` passes the flag only when the config key is on. Assemblies and MAGs are not covered. A local copy exists only while the upstream output has not been cleaned up, and a batch whose upstream output disappears before Drakkar reads the TSV fails instead of falling back to ERDA. Reaches the HPC after a release and reinstall.
## [0.15.0] - 2026-12-14

### Added

- **Merge preprocessing batches** combine existing preprocessed reads into new preprocessing entries, upload the merged reads to ERDA and write their URLs and available summed counts to ehi-core. `ehio scanning` launches them without Drakkar, and Resume retries incomplete entries.
## [0.14.1] - 2026-12-14

### Added

- **`ehio binning --mappings`** backfills per-sample mapping rates for finished batches run before 0.14.0, with an optional dry run.
## [0.14.0] - 2026-12-14

### Changed

- **`ehio binning --output` records the mapping rate of every sample mapped to each assembly.** The rates come from Drakkar's `sample_mapping_rates` and go to the new ehi-core table `assembly_mappings` (created when missing), instead of one row per entry in `assembly_samples`. A multicoverage batch of 5 samples now gives 25 rows; individual and coassembly batches get the same values as before. A mapped sample whose preprocessing is not known from the batch's entries is skipped with a warning. Requires an ehi-core that has the `assembly_mappings` table (the core still accepts the old `assembly_samples` name for older ehio versions during the transition), so deploy this release after ehi-core.
## [0.13.2] - 2026-12-02

### Changed

- **A DMB batch whose annotation setup changed no longer goes to Error.** The function annotation run now passes `--rebuild-stale-annotations` (Drakkar 2.6.11) to `drakkar annotating`, so tables built with an earlier annotation type (e.g. DMB0219: `kegg`, then the full source list) are deleted and rebuilt instead of stopping the run with "The annotation setup changed since ...". It does nothing when the setup is unchanged. Requires Drakkar >= 2.6.11.

## [0.13.1] - 2026-10-19

### Fixed

- **Batches launched from a non-login shell no longer fail with `module: command not found`.** Drakkar's rules start with `module purge; module load <tool>`, and `module` is a shell function that only login shells define (through `/etc/profile.d/modules.sh`); the screen session inherits the shell that launched it, so a launch from `bash -ic` sent PRB0276 to Error before any Slurm job existed. The generated `{batch}.sh` (every module) now defines `module` itself, before activating conda or calling drakkar: if `type module` fails it sources `MODULES_INIT`, and if `module` is still undefined it prints a clear error and stops with exit 127, which sets the batch to Error through the usual trap instead of failing later inside Snakemake. This is the single mechanism; the screen command is unchanged.
- `ehio scanning` checks, before launching and in `--dry-run`, that `module` will be available in the script's environment. If not, it warns with the cause and the fix and launches nothing (a dry run still goes through), so a batch no longer goes to Error over something that could be checked beforehand.

### Added

- `MODULES_INIT` in `config.yaml` (default `/etc/profile.d/modules.sh`): the file that defines `module`. An empty value skips the setup and the checks.

## [0.13.0] - 2026-10-19

### Removed

- **Airtable support.** ehi-core is the only backend: batches, entries, MAGs, reference genomes and statuses are read from it and written to it. This is a breaking change:
  - `AIRTABLE_TOKEN` and `--airtable-token` are no longer read. Use `EHI_CORE_PIPELINE` (or `EHI_CORE_TOKEN`) or `--core-token`.
  - `EHI_BASE`, `MAG_BASE`, `GENOME_BASE`, the Airtable table keys and every Airtable field key in the config are ignored.
  - `EHI_CORE_REQUIRED` is gone: the core is always required, so a command with no `EHI_CORE_URL` or token stops, and a write that does not reach the core fails the batch.
  - The `pyairtable` dependency is replaced by `requests`.
- **Failure-report attachments.** When a batch fails, drakkar's failure report is no longer uploaded to the batch record; the batch is still set to the error status and the report is appended to `{batch}.err`.
- **AMR result attachments.** The AMR tables and manifest are no longer attached to the AMR batch record. The files still go to ERDA, and the core keeps their URLs.

### Changed

- **Reference genomes are resolved and indexed through ehi-core.** Scanning and `ehio preprocessing` read a genome with `GET /reference_genomes/{code}`, and a freshly built index is registered with `PATCH /reference_genomes/{code}` (`ehio preprocessing --output`, `ehio reference`).

## [0.12.0] - 2026-10-19

### Changed

- **ehio uses Codeome's `EHI_CORE_PIPELINE` secret to connect to ehi-core.** An explicit `--core-token` still takes priority, and `EHI_CORE_TOKEN` remains a fallback for existing environments. Scanning passes the selected token to launched batches under `EHI_CORE_PIPELINE` without putting it in generated scripts or passing an unused legacy token to child processes.

## [0.11.0] - 2026-10-04

### Added

- **Dereplicate is a DMB task of its own, beside Profile, Taxonomy and Function.** It decides which MAGs the other tasks work on: the representatives dRep keeps when it is ticked, every MAG of the batch when it is not. A batch with no Tasks runs all four, as before. Needs the ehi-core release that adds the Dereplicate option and the Dereplicating status.
  - Dereplicate without Profile runs `drakkar dereplicating`, which needs no reads: `ehio quantifying --input --no-reads` writes the MAG and quality files without reading the samples, and `ehio quantifying --derep-output` records which MAGs dRep kept and how many. Taxonomy and Function then run on those representatives.
  - Dereplicate with Profile is one `drakkar profiling` run, as before.
  - Profile without Dereplicate maps the samples against every MAG, with `drakkar profiling --skip-derep` (drakkar 2.6.7 or later); no MAG is then recorded as kept by dereplication.
  - Taxonomy or Function with neither stages every MAG of the batch with `ehio annotating --stage --all-mags`, from the batch's MAG list alone, so no counts table is needed and a batch that was never profiled can be classified. Nothing is mapped, so neither the reads nor the samples are read.
- `ehio annotating --stage` falls back to the MAGs ehi-core records as kept by dereplication when a batch has no counts table on ERDA.

### Changed

- **Function without Dereplicate or Profile annotates every MAG of the batch**, not the dereplicated catalogue read from its counts table. The Reannotate status keeps doing that.
- **Taxonomy with Profile but without Dereplicate classifies every MAG**, since the batch is then profiled without dereplicating.

### Fixed

- **The GTDB-Tk version and GTDB release reach the MAG records.** `ehio annotating --output` reads both from the run's `gtdbtk/gtdbtk.json` (or `gtdbtk.log`) and writes them on every MAG it classifies, in ehi-core (`gtdbtk_version`, `gtdb_release`) and in Airtable, spelled as the records already spell them (`2.7.2`, `R232`). Until now a reclassified MAG kept the versions of its first classification.
- **The taxonomy of a MAG whose name lacks the `.fa` suffix is written back.** Rows of `genome_taxonomy.tsv` are matched to MAGs on the drakkar MAG id, as the gene tables already were.

## [0.10.3] - 2026-10-01

### Added

- **A DMB batch runs the tasks ehi-core's Tasks name: Profile, Taxonomy and Function, in any combination.** A batch with no Tasks runs all three, as before.
  - Without Profile, the batch works on a catalogue dereplicated and profiled long ago. Its genomes are staged from ERDA, every genome is classified or annotated again, the new results replace the old ones, and the drakkar version on the record is kept with the new one appended. A batch can now have its taxonomy redone, not only its genes.
  - With Profile alone, the batch ends Done once `ehio quantifying --output` has written its counts.
  - `ehio annotating --output --tasks` writes back the results of the tasks it names and nothing else. `--reannotate` is kept as `--tasks function`, and the Reannotate status still runs Function alone.
  - The scan prints each DMB batch's tasks. Needs the ehi-core release that adds Tasks; against an older core every batch runs all three.

### Changed

- **DMB batches are read from ehi-core alone.** `MAG_DMB_BATCH` is left empty, which switches Airtable's dereplication batch table off: the scan, every `quantifying` and `annotating` step and `set-status` find DMB batches in the core, the way MAGs already are. The Airtable token no longer reaches the MAG base, so a scan of DMB batches stopped on a 403 before it reached the core.

### Fixed

- **`ehio set-status` works for a module switched off in Airtable.** It required the module's Airtable batch table even for a batch the core alone holds, so with `MAG_DMB_BATCH` empty every status change of a DMB batch, including the exit trap of a failed run, stopped on the missing key. It now sets the status in the core alone, as it does for ENA submissions.
- **`ehio annotating --output` no longer crashes on a batch the core alone holds.** A MAG copied into the core from Airtable keeps its Airtable record id, and the output queued an Airtable update for it without an Airtable client to send it with, failing after the annotation had run and before its metrics reached the core. Such a batch now writes its MAGs and its Done status to the core only.

## [0.10.2] - 2026-09-29

### Fixed

- **DMB batches described by ehi-core are profiled again.** ehi-core's batch types are `genome` and `pangenome`, and the scan passed them to drakkar unchanged (`drakkar profiling -t genome`). drakkar only knows `genomes` and `pangenomes`; given anything else, its workflow builds nothing but its `all` rule and reports success. DMB0187's resume mapped no reads this way, and was stopped by 0.10.1's check for the counts table. The scan now translates the batch type into drakkar's `--type`, ignoring case and punctuation and reading each comma-separated type on its own, leaves an unrecognised type to drakkar's default (`genomes`), and prints the type each DMB batch is launched with.

## [0.10.1] - 2026-09-29

### Fixed

- **A resumed DMB batch no longer skips profiling that did not finish.** The resume called drakkar profiling only when the dereplicated genomes or `profiling_genomes/final/mags.tsv` were missing, but both are written before the genome catalogue is indexed and the reads are mapped. DMB0187 stopped at the index (drakkar 2.6.1 waited for `.bt2` files while bowtie2 wrote a large `.bt2l` index), and its resume went straight on to annotation: no reads were mapped, `ehio quantifying --output` uploaded no counts and recorded all 266 mappings without a rate, and the batch was annotated as if profiled.
  - The resume now calls drakkar until `profiling_genomes/final/counts.tsv` exists, and runs `ehio quantifying --output` again when the counts table is newer than its last run.
  - The script requires the counts table, not the dereplicated genomes, before the output step, so a profiling run that ends without counting the reads stops the batch with an error.
  - An Airtable batch whose `MAG_DMB_ENTRY` records already exist has the mapping rates measured now written into them, instead of keeping the rates they were created with. A rate is never replaced by an empty one.

## [0.10.0] - 2026-09-22

### Added

- **`ehio ena` deposits the hologenomes of an ENA submission in the European Nucleotide Archive.** It takes over from the Snakemake ENA upload of EHI_bioinformatics (`5_ena_upload.snakefile`), reading everything from ehi-core instead of Airtable. An ENA submission (`EHS…`) lives in ehi-core alone: staff name its ENA study and paste its hologenomes into it, and for each hologenome still without a run accession ehio downloads the raw reads, registers a sample, an experiment and a run with ena-upload-cli, and writes the four accessions onto the hologenome (and a new ENA sample's onto its sample) in the core as soon as ENA holds them. The submission ends Done, or Error with a Log naming each hologenome ENA did not take and why. Needs the ehi-core release that adds ENA submissions and the copy of the laboratory's samples.
  - **One ENA sample per lab sample.** A later library of a sample ENA already knows is added to that sample instead of registering it again, and the sample's alias is looked up at ENA from its accession, since ena-upload-cli refers to existing objects by alias and the earlier pipelines used different ones. The earlier pipeline registered one ENA sample per EHI number.
  - What ENA is told about each sample is read from the sample the hologenome links to in ehi-core, the core's copy of the laboratory's Samples table (`ENA_SAMPLE_FIELDS` maps checklist columns to its columns), and checked against checklist ERC000013's mandatory fields before anything is downloaded. `project name` is the submission's study, as before. The host's life stage now reaches ENA as `host life stage`; the earlier pipeline sent it as `host lifestage`, which the checklist template dropped. The laboratory's table puts the host's species where ENA wants the sample's scientific name, so none is sent and ENA's taxonomy names it from the taxon id (feces metagenome).
  - A submission can be launched again at any time: deposited hologenomes are skipped, and an experiment or run ENA says it already holds (from a run that stopped before writing back) is taken with the accession ENA names. The ENA accessions are read by alias from ENA's receipt, not by column position.
  - `--dry-run` writes the tables without sending anything, and `--test` submits to ENA's test server and keeps no accession. The Webin account comes from `ENA_USERNAME`/`ENA_PASSWORD` or `ENA_SECRET_FILE`, never the config.
  - `ehio scanning` launches ENA submissions set Ready in ehi-core, and `ehio set-status`, `stop`, `jobs` and `remove` take `-m ena`.
- `ena-upload-cli` (0.10.2 or later) is a dependency of ehio. It pins pytest 7.4 among its own requirements, so the `dev` extra now takes pytest 7.4 or later.
## [0.9.3] - 2026-09-21

### Added

- **ehio jobs take turns writing to ehi-core.** Several jobs can finish together on the cluster, and one of them may be bringing thousands of MAGs. Every write to the core now happens in a run: ehio asks the core for its turn (`POST /api/pipeline/runs`), names its run on each request (`X-Pipeline-Run`), reports how far it has got after each one, and lets go at the end, so jobs write one after another and staff see in the core's editor what is being written. A write of many records is one run, so no other job writes between its requests.
  - A job that finds the core busy says what is being written, waits and asks again, and says so when its turn comes. `EHI_CORE_WAIT_MINUTES` (120 by default) is how long it waits at the most; after that the write fails like any other, under `EHI_CORE_REQUIRED`'s rules.
  - A run that lost the core by going quiet waits for a new turn at its next write. A progress report or a let-go that fails does not fail the batch: the core lets go of a silent run within 10 minutes.
  - A core too old to take turns is written to as before.

## [0.9.2] - 2026-09-21

### Fixed

- **A status that did not reach ehi-core is no longer reported as set.** The scan wrote the status of a launched batch to the core the way it mirrors Airtable's facts, so a refused or failed write was only a warning saying "Airtable has it" — even for a batch only the core holds — and the scan still printed `status → 'Running'`. The batch ran while its record kept saying `Resume`. The scan now writes the status to the core outright, as it does to Airtable: a batch it has just launched whose status the core will not take stops the scan with the core's reason and a request to set the status by hand, and any other status the core refuses is reported as not set. `ehio set-status` does the same for a batch only the core holds, which is where a failed run's exit trap reports its error.
- **`ehio binning --output` writes an assembly's metrics to ehi-core again.** Each sample's mapping rate was sent as a column of the assembly, `assembly_mapping_percent`, which the core no longer has: it keeps the rate on the assembly's sample (`assembly_samples.mapping_percent`), since a coassembly has one per sample. The core refused the whole row, so the assembly's length, N50, contigs and bins did not reach it either (`Assemblies has no writable column assembly_mapping_percent`). The assembly now gets its metrics without the rate, and each sample's rate goes to its own row, found by assembly and preprocessing, in a write of its own. A batch the core holds names each sample's preprocessing itself. An Airtable batch names it through `EHI_ASB_ENTRY_PREPROCESSING`, which also re-sends the batch's grouping first, so a batch launched before the core knew its samples has a row for each rate. With that key empty, the rates stay in Airtable only. This needs the ehi-core release that lets the pipeline update `assembly_samples` and accepts an Airtable record id in a grouping.

## [0.9.1] - 2026-09-20

### Added

- **`ehio scanning` scans ehi-core as well as Airtable.** The scan that reads Airtable's batch statuses and launches what it finds waiting now reads ehi-core's too, so a batch can be created in either database while the EHI moves off Airtable. The core is read through a new pipeline route, `GET /api/pipeline/{table}/pending`, which takes one `status` parameter per status to look for (`SCANNING_TRIGGER_STATUS`, `SCANNING_RESUME_STATUS`, `SCANNING_RERUN_STATUS`, and `SCANNING_REANNOTATE_STATUS` for a DMB batch) and matches each however it is capitalised.
  - A batch both databases hold is launched **once**. It keeps the code Airtable gave it, because the run directory and the screen session are named after that, and is otherwise described by the core: the boosts, the assembly or profiling type, the ANI threshold, the annotation type and the reference genome. When the two disagree about what the batch is waiting for, that is printed and the core's answer is taken.
  - A batch only the core holds is launched too, read entirely from the core, and every status the scan sets — launched, or the error status a launch failure leaves — is written to the core alone.
  - A batch only Airtable holds is launched as before, and the status write creates its row in the core, as every other Airtable fact already reaches it.
  - The genome tables stay in Airtable, so a core batch names its reference genome by code; the resolver already accepted a code as well as an Airtable record id.
  - A core that can't be reached, or one too old to know the route, is reported and the scan carries on with Airtable, unless `EHI_CORE_REQUIRED`. With `EHI_CORE_URL` empty the scan is Airtable's alone, as before.
  - An Airtable batch table that isn't configured no longer ends the scan for that module: the core is still scanned.
- **A batch can be run from ehi-core alone.** Every command takes its batch from whichever database holds it: Airtable is looked in first, because it holds today's batches, and a batch it does not hold is read from the core — its input files, its results and its status all handled there. Emptying a module's Airtable keys (`EHI_BASE`/`MAG_BASE`, its batch table and its batch code field) leaves the core as the only database looked at, which is how Airtable is switched off once a module has moved.
  - New pipeline routes: `GET /api/pipeline/{table}/{code}/entries` gives what a batch works on — the raw read URLs of a preprocessing batch's libraries, one row per sample of each assembly of a binning batch, the assemblies of an AMR batch, the samples queued in a dereplication batch — together with the batch's own row, since that is what the run is launched with. `POST /api/pipeline/assembly_batches/{code}/assemblies` sets which preprocessed samples each assembly was built from.
  - The writers already read a record as `rec.get("fields", rec)`, so the core's rows go through them unchanged; `ehio.batches` says which key holds what for each database.
  - Two things stay in Airtable and are read from there whichever database holds the batch: the reference genome table (a core batch names its genome by code, which the resolver already accepted) and the laboratory tables. A failure report needs an Airtable record to attach to, so a core batch keeps its result files on ERDA and the core keeps their URLs.

### Changed

- **An assembly names every preprocessed sample it was built from.** One sample per assembly says everything about an individual assembly and nothing about a coassembly; Airtable keeps it the other way round, one row per sample carrying the assembly code it belongs to, which is how a binning run's sample sheet is written. ehi-core holds these as `assembly_samples`, which also carry each sample's mapping rate, Nonpareil completeness and BAM, and the `entries` route unfolds them back to Airtable's shape so the sheet comes out the same whichever database it was read from. `ehio binning --input` tells the core the grouping it read from Airtable.

- **`ehio set-status` and `ehio stop` work on a batch only ehi-core holds.** Both used to stop at "batch not found" when Airtable had no record, which would have left a core-only batch stuck at `Running` when its run failed — the exit trap of the launch script has nothing but `set-status` to report an error through. They now set the status in the core alone, and say so. A batch neither database holds is created in the core with the status, as every ehio write to the core is, and that is reported. A failure report still needs an Airtable record to attach to, so it is skipped with a message.

## [0.9.0] - 2026-09-18

### Added

- **Everything ehio writes to Airtable is written to ehi-core too.** ehi-core is the EHI's own database for the bioinformatic pipeline, taking over from the Airtable tables as they run out of room. It covers batch statuses (scanning, `set-status`, `stop`, done), ehio and drakkar versions, QC, assembly, AMR and annotation metrics, and the DMB mappings. ehio reaches the core at `EHI_CORE_URL` with the pipeline token (`EHI_CORE_TOKEN` or `--core-token`, the `core-pipeline-token` secret). `ehio scanning` passes the token on to the batches it launches.
  - Records are matched by the codes Airtable gave them. A batch, entry or hologenome created in Airtable after the core was loaded is added from its Airtable record the first time ehio reads it, so an output step always has a row to write to. Facts copied from Airtable only fill empty cells.
  - The core stores the file URLs Airtable builds with formulas, so ehio writes the public ERDA address of what it uploads: the reads and host BAM of a preprocessing, each assembly, each MAG's FASTA, the AMR gene calls and the hits and loci tables. `ERDA_SHARE_BASE` is the share that maps onto `SFTP_REMOTE_BASE`.
  - `quantifying --output` records which of a batch's MAGs dereplication kept, read from the counts table. Airtable only ever held their number.
  - While Airtable is still the record, a core that can't be reached, or a record it refuses, is reported and the batch carries on. `EHI_CORE_REQUIRED: "true"` fails the batch instead. A write the core refuses as a whole is retried record by record, so one bad record costs only itself. Until a token is set, ehio runs on Airtable alone and says so. `EHI_CORE_URL: ""` switches the core off.
  - New config keys: `EHI_CORE_URL`, `EHI_CORE_REQUIRED`, `ERDA_SHARE_BASE`, and the optional `EHI_ASB_ENTRY_PREPROCESSING`, which links a new assembly to its preprocessing in the core.

### Changed

- **MAGs live in ehi-core alone.** Airtable's MAG table is full, and two databases each numbering new MAGs would give one EHM code to two genomes. With the core in use:
  - `ehio binning --output` creates a batch's new MAGs in the core only, after their FASTAs reach ERDA, and the core numbers them.
  - `ehio quantifying --input` and `ehio annotating --stage`, `--input` and `--output` read a DMB batch's MAGs from the core. The MAGs linked to the batch in Airtable are first copied in, including how far each was annotated, and linked to the batch there.
  - `ehio annotating --output` still annotates the MAGs Airtable holds there, and every MAG in the core.
  - These commands stop when the core can't be reached, rather than run on only the MAGs Airtable knows about.

### Fixed

- **A full Airtable table is reported as a full table.** Airtable caps how many records a single table may hold, separately from the base's total — on an Enterprise plan a base can take 250,000 records but one table only 100,000 — and rejects further creates with a 422 carrying `LIMIT_CHECK_TOO_MANY_RECORDS_IN_TABLE`. ehio passed that on as "a field id or value does not match the table schema", the explanation for every other 422, which sent the reader to check field ids that were fine while the base's usage showed plenty of room. The error now says the table is full and that this is a per-table cap the base's free space does not lift. A 422 for a full base gets its own message too.

## [0.8.3] - 2026-09-17

### Added

- **`ehio amr --output` sends the AMR run's gene calls to ERDA.** Before AMRFinderPlus runs, `drakkar amr` calls genes with prodigal and keeps them as `amr/raw/prodigal/{assembly}.faa` (proteins) and `.ffn` (nucleotides). These now go to `{SFTP_REMOTE_BASE}/AMR/{batch}/genes/` as `{assembly}.faa.gz` and `{assembly}.ffn.gz`, over the same connection as the result tables. wmw 0.6.12 added the same transfer.
  - The `.ffn` is about as large as the assembly, so both files are gzipped straight into the SFTP connection, as the binning assemblies are, and no temporary `.gz` is written to the local disk. Each file is written under a `.part` name and renamed only when it is complete, so an interrupted transfer never leaves a truncated file that looks finished.
  - A transfer runs in the batch's own screen session, and only after `amr/amr_qc.tsv` exists. That means prodigal has finished writing the files, so ehio does not need the separate screen session wmw uses.
  - Files already on ERDA are skipped, so a resumed batch only sends what is missing. `--rerun` deletes `AMR/{batch}` before anything is sent, and that includes `genes/`. A failed transfer fails the batch, as a failed table transfer does.
  - The `.gff` and `.amrfinder.gff` files in the same folder are AMRFinderPlus intermediates and are not sent. A run whose output has no prodigal folder finishes as before.

## [0.8.2] - 2026-09-07

### Added

- **A finished DMB batch can have its genomes functionally annotated again under the current drakkar**, without being dereplicated or profiled again. Setting a batch to the new `SCANNING_REANNOTATE_STATUS` (default `Reannotate`) launches it like any other pending batch; only DMB batches are scanned for the status, since they are the one module whose results hold a genome catalogue that can be put back on disk and annotated on its own. Until now `ehio annotating` had no launch path of its own — it existed only as the tail of a `quantifying` batch — so re-annotating an old batch meant going through `Resume`, which calls `drakkar profiling` again and needs the reads and the PPR links the annotation itself has no use for.
  - **`ehio annotating --stage`** puts the batch's genomes back on the cluster. Airtable records how many MAGs came out of dereplication but not which ones, so the catalogue is read from the batch's own counts table on ERDA — `DMB/{batch}/{batch}_counts.tsv.gz`, one row per dereplicated genome — and each of those genomes is downloaded from the FASTA URL on its `MAG_ENTRY` record, decompressed, and written as `{mag}.fa` into `profiling_genomes/drep/dereplicated_genomes`, which is where a profiling run would have left it. A genome already staged is kept, so a re-annotation that stopped halfway downloads nothing twice, and `--redownload` forces a fresh copy. A genome with no MAG record, no FASTA URL, or a URL that cannot be downloaded stops the batch before drakkar starts, with every problem reported at once instead of one per run. `--genomes-file` supplies the catalogue by hand for a batch whose counts table is missing or oddly shaped.
  - The launch script of a re-annotation is the functional annotation and nothing else: stage, gene annotation over the staged catalogue, and — for an `all` batch — cluster annotation. `drakkar profiling` and `ehio quantifying --output` are not called at all, so the counts, the mapping rates and the dereplicated MAG count already in Airtable are left exactly as they are.
  - **Taxonomy is not re-run**, and the taxonomy already recorded is not touched. A genome's classification is a property of the genome, fixed when it was binned; dereplicating it neither changes it nor produces a better one, so re-running GTDB-Tk over a DMB catalogue would rewrite the ranks of every MAG in it against whichever GTDB release happened to be installed — a different operation from annotating them again. `--reannotate` therefore makes `ehio annotating --output` skip the taxonomy side entirely: the ranks on the `MAG_ENTRY` records, and `{batch}_genome_taxonomy.tsv.gz` and the trees in `DMB/{batch}` on ERDA, are left as they are even when the output directory holds a `genome_taxonomy.tsv` from some earlier run.
  - `ehio annotating --input` runs with `--rerun` on this path. After a finished batch every MAG already carries the batch's annotation level, so without it the input step would write an empty file and the `[ -s ... ]` guard would skip the whole annotation — the batch would go to `Done` having run nothing. That also leaves the cluster-upgrade file empty, so the single `function` run covers the whole catalogue.
  - The drakkar version already on the batch record is kept and the new one appended to it (`2.4.4/2.5.0`) rather than overwriting it. A re-annotation runs in an output directory holding the annotation runs and nothing else, so the version read from it knows nothing about the drakkar that dereplicated and profiled the batch however long ago; that version survives only in Airtable. `--rerun` alongside `--reannotate` replaces `ANN/{batch}` on ERDA, whose per-genome tables the new ones supersede.
  - A re-annotation clears a stale Snakemake lock first, like a resumed batch, so a run that was killed can simply be set back to `Reannotate`.

## [0.8.1] - 2026-09-02

### Added

- The AMR run manifest is attached to the AMR batch record. `drakkar amr` writes `amr/manifest.yaml` — the provenance record naming every assembly in the run, the tool and database versions behind each result, and the parameters they ran with — and `ehio amr --output` transferred it to `AMR/{batch}` on ERDA but attached nothing to Airtable, so the record showed the five result tables with no way to tell from Airtable what produced them. It now goes to the attachment field `EHI_AMR_BATCH_FILE_MANIFEST` alongside the tables, batch-prefixed as `{batch}_amr_manifest.yaml` and with the same rerun, already-attached and size handling. A run whose output holds no `manifest.yaml` still finishes as before.

## [0.8.0] - 2026-09-01

### Fixed

- `ehio annotating --output` never wrote a single functional annotation metric to `MAG_ENTRY`. `coding_density`, `genes_number`, `genes_unannotated`, `genes_kegg` and `annotated` have been empty on every MAG since the module was added. drakkar names the per-genome gene table after the genome FASTA with its suffix stripped and `_genes` appended — `EHA00123_bin_1.fa` gives `final/EHA00123_bin_1_genes.tsv` — and ehio keyed the parsed table by the file stem plus `.fa`, `EHA00123_bin_1_genes.fa`, which is the name of no MAG record. The gene table and the MAG record are now matched on the drakkar MAG id, the FASTA name with its suffix stripped, which is how the taxonomy table has always been keyed. Only `*_genes.tsv` is read: the `*_clusters.tsv` written beside it is a different table with a different schema and was being parsed as a gene table too.
  - `MAG_ENTRY_ANNOTATED` was part of that: it is set as the metrics are written, and it is what `ehio annotating --input` reads to decide which genomes still need annotating. Empty for every MAG, no genome ever matched the batch's annotation level, so every DMB batch sent every one of its genomes through the full annotation again, however often they had been annotated before.
- The per-genome gene table is parsed as the long-form table drakkar has written since 2.0.0. That release replaced the wide table — one row per gene, one column per database — with a lossless evidence table holding one row per accepted hit, so a gene appears once per source, once more for every additional ranked hit within a source, and always at least once as a `prodigal` row carrying the gene call itself. The `kegg`, `ec`, `pfam` and `cazy` columns ehio read are gone. Read as if it were still the wide table, a MAG with 3 genes and 7 hit rows reported 7 genes, 0 of them with KEGG, all 7 unannotated, and a coding density of 2.52 — a figure that cannot exceed 1. Every metric is now counted over distinct genes: `genes_number` is the genes drakkar predicted, `genes_kegg` those with a KEGG hit, `genes_unannotated` those with no KEGG, Pfam or CAZy hit, and coding density sums each gene once, using the explicit `contig` column and drakkar's 1-based inclusive coordinates. The 1.x wide table is still read, recognised by having no `source` column.
- `cluster_annotations.tsv.xz` is transferred to `Data/DMB/{batch}/` as `{batch}_cluster_annotations.tsv.xz`, alongside the gene table that was already going there. `ehio` asks drakkar for cluster annotation — that is what the `all` annotation type and the `genes` → `all` upgrade path are for — and then left the dbCAN gene clusters, antiSMASH regions, geNomad mobile elements and defense systems behind in the output directory.
- ehio reads the output layout drakkar 2.5.0 introduced. That release collected everything a run records about itself — the run metadata (`drakkar_<run id>.yaml`), the failure table, the Snakemake log and the benchmark roll-up — into a `logging/` subdirectory of the output directory, and renamed the failure table from `drakkar_<run id>_failures.tsv` to `drakkar_<run id>.failures.tsv`. Two things in ehio looked for those files in the output root and quietly stopped finding them:
  - The guard that catches a drakkar call exiting 0 without running anything — a Snakemake lock left by a killed batch, a missing input file — reads the run metadata and checks it is stamped `status: success`. With no metadata in the output root it took the directory for one written by a drakkar too old to record runs and skipped the check altogether, which is exactly the silent-failure path it exists to close. It now searches `logging/` and the output root, so it keeps working under both layouts and for a batch launched under one and resumed under the other. The run id is matched by shape (`drakkar_<8 digits>-<6 digits>.yaml`) rather than by a `drakkar_*.yaml` glob, which also stops the benchmark roll-up an older drakkar wrote beside the metadata as `drakkar_<run id>_resources.yaml` from being read as a run.
  - The failure table attached to the batch record on error is found again. A failed batch under drakkar 2.5.0 was still flagged as failed in Airtable, but with no table to say which jobs died and why. Both directories and both file names are searched, and the newest table across them wins.

### Changed

- The drakkar version written to a finished batch (`EHI_PPR_BATCH_DRAKKAR_VERSION` and its binning, quantifying and AMR counterparts) is read from the run metadata in the output directory instead of from `drakkar --version`. The field now says which version actually produced the results rather than which one happens to be installed when the batch is wrapped up — the two differ whenever drakkar was updated while the batch was queued or running, which is how a batch finished by 2.4.5 was recorded as processed by 2.5.0.
- A batch processed by more than one drakkar version reports all of them, oldest run first and separated by a slash: `2.4.4/2.4.5`. One batch holds one metadata file per drakkar run — quantifying alone calls drakkar four times, and a resumed batch adds a run for every launch — so an upgrade midway through a batch leaves part of the results built by each version. A failed run counts too, since the run that resumes it builds on what it left behind, while a run of a command that executes no workflow (`drakkar config` wrote run metadata as well in older versions) does not.
- `ehio annotating --output` writes the drakkar version of a DMB batch again as it marks the batch done. It is the last step of the batch, and the taxonomy, function and cluster annotation runs all happen after `ehio quantifying --output` has written the version of the profiling run — so without this, the one module that calls drakkar four times could never report an upgrade that happened between the first call and the last.
- Both layouts are read, so a batch that ran under drakkar 2.4.x still reports its version. When the output directory holds no run metadata at all — it was cleaned up, or the drakkar that ran predates the metadata — the installed drakkar is asked as before. The version is now read at the start of `ehio <module> --output`, while the output directory is certain to still be there, rather than after the transfer that may delete it.

### Notes

- Two drakkar changes in the same range need nothing from ehio, but change what a finished batch looks like. `MIN_BINNING_ASSEMBLY_MB` (drakkar 2.5.0, default 10 MB) is now applied by all four binners, so an assembly below it yields no bins at all: the entry comes back with `bins_number` 0 and no MAG records, where `metabat2` alone used to produce some. And the drakkar 2.4.4 fix that stops MetaBAT2 handing its unbinned contigs to Binette corrects the `metabat2_bins` column of `cataloging.tsv`, which ehio does not read — the `final_bins` column it does read is unaffected.
## [0.7.0] - 2026-08-31

### Added

- **`ehio amr`**, a fourth module bridging the `drakkar amr` workflow: AMRFinderPlus, CARD/RGI and geNomad mobility context run over the assemblies of an AMR batch. The AMR batch table lives in `EHI_BASE` and is the one table that has no entry table of its own — it links straight to the assembly records of `EHI_ASB_ENTRY` through `EHI_AMR_BATCH_LIST_ASSEMBLIES`, so an assembly can be sent through the AMR workflow at any point after the binning batch that produced it, and can belong to several AMR batches.
  - `ehio amr --input` follows those links, downloads each assembly FASTA from `EHI_ASB_ENTRY_ASSEMBLY_URL` into `{EHI_AMR_OUTPUT_BASE}/{batch}/data/assemblies`, and writes the `assembly_id` / `assembly_path` / `assembly_type` manifest that `drakkar amr -f` reads. The download step exists because `drakkar amr` inspects and hashes every assembly before the run: unlike `drakkar preprocessing`, which is handed read URLs, it takes local files only. Files already in the staging directory are kept, so a resumed batch downloads nothing twice, and `--redownload` forces a fresh copy. Assemblies that have no file, cannot be downloaded, or are not named as a FASTA drakkar accepts stop the batch before drakkar starts, with every problem reported at once instead of one per run.
  - `ehio amr --output` writes one row of `amr/amr_qc.tsv` per assembly back to `EHI_ASB_ENTRY` — `amrfinder_hits`, `rgi_hits`, `mobility_regions`, `amr_loci`, `multi_tool_loci`, `mobility_links` and `mobile_loci`. The `amrfinder_hits_without_coordinates` and `rgi_hits_without_coordinates` columns are diagnostics of the callers rather than results and are not written.
  - The five aggregate tables (`amr_hits`, `amr_loci`, `amr_drug_classes`, `amr_mobility`, `mobility_regions`, all `.tsv.xz`) are transferred batch-prefixed to `{SFTP_REMOTE_BASE}/AMR/{batch}`, together with gzipped copies of `amr_qc.tsv` and `assembly_summary.tsv` and the `manifest.yaml` provenance record, and the same five tables are attached to the AMR batch record. Airtable caps an attachment upload at 5 MB of base64, so a table above that is reported and left on ERDA only rather than failing the batch. A rerun clears the attachment fields first, since Airtable's upload endpoint appends instead of replacing.
  - Every batch runs as `metagenome`, written into the `assembly_type` column of the manifest, which selects the Prodigal mode and RGI's `--low_quality` handling. `write_amr_manifest` takes the type per row, so isolate batches are a config field away if the database ever holds them.
  - `ehio scanning` picks AMR batches up like any other module, `ehio stop`, `ehio jobs`, `ehio remove` and `ehio set-status` take `-m amr`, and batches run in the new `AMR` folder (`EHI_AMR_OUTPUT_BASE`, default `/projects/ehi/data/AMR`).

### Changed

- An attachment that is too large for Airtable is now recognised from the file size instead of after the file has been base64-encoded in memory, so an oversized result table is reported without a several-hundred-MB memory spike first.

### Notes

- `EHI_AMR_BATCH_LIST_ASSEMBLIES` must be the linked-record field of the AMR batch table, not the batch code. A field that is not a linked-record field comes back from Airtable as a string, which would be walked character by character and leave the batch looking empty; `ehio amr` reports it as a config error instead.
## [0.6.4] - 2026-08-20

### Changed

- `ehio annotating --output` uploads the genome taxonomy table to `Data/DMB/{batch}/` compressed and batch-prefixed, as `{batch}_genome_taxonomy.tsv.gz` instead of the plain `genome_taxonomy.tsv`, and the unified gene annotation file as `{batch}_gene_annotations.tsv.xz` instead of `gene_annotations.tsv.xz`. Both renamings happen at transfer time — the local `annotating/genome_taxonomy.tsv`, which the Airtable update parses, and `annotating/gene_annotations.tsv.xz` are left in place, and the temporary files created for the upload are removed afterwards even if the transfer fails. The tree files and the checkm2 quality report are transferred under their own names as before.

## [0.6.3] - 2026-08-20

### Added

- The MAG info table drakkar now writes to `profiling_genomes/final/mags.tsv` — genome size, completeness, contamination, contig count and the rest of the per-MAG metrics — is uploaded to the batch DMB folder as `{batch}_mag_info.tsv.gz`, alongside `{batch}_counts.tsv.gz` and `{batch}_bases.tsv.gz`. A batch whose drakkar build does not produce the file is unaffected: the step reports it as missing and transfers the other two.
- A `Done` DMB batch set back to `Resume` now regenerates the MAG info table and uploads it, instead of finishing without it. The resumed launch script calls drakkar whenever `mags.tsv` is missing — not only when the dereplicated genomes are — and Snakemake builds that one target from the results already in the output directory, leaving dereplication, profiling and annotation alone. The upload step, which a resumed batch skips once it has run, runs again whenever `mags.tsv` is newer than the last upload, so the file drakkar has just produced reaches the DMB folder.

## [0.6.2] - 2026-08-18

### Fixed

- A resumed batch could go straight to `Done` without drakkar ever running again. drakkar reports several of its own errors by printing a message and returning, which leaves its exit status at **0** — most importantly the Snakemake lock a killed batch leaves behind in the output directory (`Output directory is locked and no interactive prompt is available`), and an input file it cannot find. `set -e` read that as a successful workflow, `ehio <module> --output` found no results, warned, and set the batch to the done status. Three changes close it:
  - Every drakkar call in the launch script is now bracketed by a check of the run metadata drakkar writes next to the results (`drakkar_<run id>.yaml`, stamped `status: success` once the workflow ends). A call that exits 0 without starting a run, or whose run did not finish, fails the script, so the exit trap sets the error status. Older drakkar builds that write no run metadata are not affected: the check is skipped when the output directory holds no metadata at all, and the product check below still applies.
  - The products each step must have left behind (`preprocessing/final`, `cataloging/final`, the dereplicated genomes, `annotating/genome_taxonomy.tsv`) are required before the matching `--output` step runs, and `ehio binning --output` refuses a batch whose `cataloging/final` is missing instead of reporting nothing and marking it done. `ehio preprocessing --output` fails on a missing `preprocessing/` directory as well, where it used to return quietly and leave the batch in the launched status.
  - A resumed batch clears the stale Snakemake lock first (`drakkar unlock`), which is what lets it continue from the checkpoint at all, and rebuilds its input file if the run directory no longer holds one, instead of handing drakkar a path that does not exist.
## [0.6.1] - 2026-08-18

### Fixed

- `ehio stop` crashed with `ValueError: too many values to unpack (expected 4)` before doing anything, for every module. `_SET_STATUS_CFG` gained a fifth key (the error-files field) when failure reports started being attached to batch records, and `cmd_set_status` was updated to read it while `cmd_stop` kept unpacking four — so no batch could be stopped through ehio since. `cmd_stop` now ignores the extra key, and the command is covered by tests that run it for all three modules.

## [0.6.0] - 2026-08-18

### Added

- `ehio stop` now cancels the Slurm jobs of the batch, not just its screen session. Killing the session only ever killed the drakkar/snakemake driver: every job it had already submitted kept running, kept writing into the output directory, and kept occupying the queue after the batch was marked `Stopped`. The session is quit first and the jobs cancelled after — the other order makes the still-live workflow resubmit them, since the drakkar slurm profile runs with `retries: 3` and `keep-going`. The queue is re-checked after cancelling, so jobs submitted in the meantime are caught too. `--keep-jobs` restores the old behaviour for the cases where the submitted work is worth finishing.
  - Jobs are matched to a batch in two independent ways, so orphans left behind by an already-dead session are cancelled as well: by the directory they were submitted from (`{MODULE_OUTPUT_BASE}/{batch}` or `{RUN_BASE}/{batch}`, since the launch script cds into the output directory before calling drakkar), and by the snakemake run ids the Slurm executor uses as job names and logs as `SLURM run ID: <uuid>` into `{RUN_BASE}/{batch}/{batch}.out`. A batch can carry several run ids: quantifying calls drakkar more than once, and a resumed batch adds another run.
- `ehio jobs -m MODULE -b BATCH` lists the queued and running Slurm jobs of a batch — job id, state, elapsed time, partition and name, with a per-state summary — using the same matching as `ehio stop` and cancelling nothing.

### Fixed

- A stopped batch is no longer flagged as an error. `ehio stop` set the status to `Stopped` and then killed the session, whose exit trap ran `ehio set-status --status Error` on the way out and overwrote it. `ehio stop` now drops a `.ehio_stopped` marker in the run directory before killing anything and writes the status last; the exit trap of the launch script checks for that marker and reports the stop instead of building a failure report. The marker is deleted at the start of every launch, so it cannot silence the error reporting of a later run.

### Notes

- `ehio jobs` needs `squeue` on `PATH` and `ehio stop` also needs `scancel`. Where they are missing (a laptop, a non-Slurm host), `ehio stop` still kills the session and updates the status, and says that the jobs were left alone.
## [0.5.0] - 2026-08-15

### Added

- Assembly type support in the binning module. `EHI_ASB_BATCH_TYPE` (`fldNQm1mdTIKkGaVC` in `EHI_ASB_BATCH`) was declared in the config but never read; it now drives the run and takes three values: **Individual**, **Coassembly** and **Multicoverage**. Punctuation and case are ignored, so `Co-assembly` is read the same as `Coassembly`, and a batch with the field unset behaves exactly as before.
  - **Multicoverage** adds `-c/--multicoverage` to `drakkar cataloging`. Every sample of the batch is assembled on its own and then mapped against every assembly of the batch, so the binners see a coverage profile per assembly instead of a single depth. No `coverage` column is written to the sample info TSV, which is what makes drakkar map all samples to all assemblies; per-batch coverage subgroups are not exposed.
  - **Individual** and **Coassembly** are unchanged in behaviour: the grouping still comes from the assembly codes of the entries, and entries sharing a code are co-assembled.
- `ehio binning --input` checks the assembly codes of the entries against the declared batch type. A **Multicoverage** batch whose entries share assembly codes is refused before the TSV is written, because drakkar rejects `--multicoverage` on co-assembled samples by printing a message and exiting **0** without running anything — the batch would otherwise look launched, produce no output, and only fail later in `ehio binning --output`. A batch typed **Individual** with shared codes, or **Coassembly** with none, only warns: those run exactly as their codes say.

### Notes

- Multicoverage is *n* assemblies × *n* mappings. A 50-sample batch is 2500 mapping jobs where an individual batch is 50, so batch size matters much more for this type.

## [0.4.6] - 2026-08-15

### Changed

- `ehio binning --output` now uploads the **assemblies** to `Data/ASB/{batch}/`, compressed. drakkar writes them to `cataloging/megahit/{assembly}/{assembly}.fna`, which is outside `cataloging/final/` and was therefore never transferred: the only copy was deleted along with the output directory once `CLEANUP_OUTPUT_DIR` kicked in, so the assemblies behind every existing MAG are gone from ERDA. Each one is now streamed through gzip straight into the SFTP connection, so a multi-GB assembly never needs a second copy on the local disk. An assembly already on ERDA is skipped, which keeps a re-run of `--output` cheap.
  - They land as `Data/ASB/{batch}/{assembly}_contigs.fasta.gz`, the name assemblies have carried on ERDA since before ehio (`ASB/ABB0112/EHA00405_contigs.fasta.gz`), rather than drakkar's own `{assembly}.fna` — so batches uploaded from now on sit under the same naming as everything already there.
- The bin FASTAs are no longer uploaded to `Data/ASB/{batch}/`. The whole `cataloging/final/` tree was mirrored there, and that tree contains the per-assembly subdirectories holding the bins — so every bin was transferred twice: once uncompressed into `ASB/{batch}/{assembly}/{assembly}_bin_{n}.fa`, and once gzipped into `MAG/{batch}/{assembly}_bin_{n}.fa.gz`. Only the batch-level tables at the root of `cataloging/final/` (`all_bin_paths.txt`, `all_bin_metadata.csv`, the per-assembly `{assembly}.tsv` and the `{batch}_output.tsv` summary) now go to `ASB/{batch}/`; the MAG upload is unchanged. Bins already uploaded to `ASB/` by an earlier version have to be removed by hand.

## [0.4.5] - 2026-08-14

### Fixed

- The reference index upload crashed with `TypeError: TarFile.__init__() got an unexpected keyword argument 'compresslevel'` on Python 3.11, which is what the cluster environment runs. `tarfile.open` only pops `compresslevel` for stream modes (`w|gz`) from Python 3.12 onwards; on 3.11 it forwards it to `TarFile.__init__`, which does not take it. The gzip layer is now built explicitly with `gzip.GzipFile`, so the compression level applies on every supported version. This is what left an empty `Data/REF` directory in 0.4.3: the upload was reached, the remote directory created, and the archive then failed on its first write.

## [0.4.4] - 2026-08-14

### Fixed

- Reference genome indexes were uploaded to `{SFTP_REMOTE_BASE}/REF/`, but the genome tarballs on ERDA live in `Data/GEN/`. `SFTP_REMOTE_REFERENCE_DIR` now defaults to `GEN`, so an index uploaded by 0.4.3 into `Data/REF/` has to be moved by hand.
- `ehio preprocessing --output` deleted the drakkar output directory even when the reference index upload had just failed, which destroyed the only copy of the index and left no way to retry short of rebuilding it. The output directory is now kept when the upload raised an error or found more than one reference, and the command prints the `ehio reference` line to retry with. The failing exception type is included in the warning.

### Added

- New `ehio reference -b BATCH [-l DIR]`, which performs only the reference-index step of `ehio preprocessing --output` — archive the index, upload it, flag the genome as indexed — for a batch whose drakkar run has already finished. Nothing is sent through snakemake again.
  - `-l` accepts either the drakkar output directory or its `data/references` directory, so a batch whose output directory was partly cleaned up can still be finished from the index alone.
  - `--force` re-uploads an index that is already on ERDA and ignores an existing indexed URL on the genome record.
  - The command exits non-zero with the reason when there is nothing to upload (no reference on the batch, no complete index under `-l`, several references in the same directory, or the archive uploaded but the Airtable flag not written), so it can be run over a list of batches.

## [0.4.3] - 2026-08-14

### Added

- Reference genomes that are not yet indexed on ERDA are now indexed once instead of once per batch. A preprocessing batch whose genome record has no `EHI_GENOME_URL_INDEXED` is launched with `-r`, so drakkar runs `bowtie2-build` on the raw FASTA — and the index it produced was then thrown away with the output directory. `ehio preprocessing --output` now archives that index (the reference FASTA plus the six Bowtie2 files, renamed to the genome code), uploads it to `{SFTP_REMOTE_BASE}/{SFTP_REMOTE_REFERENCE_DIR}/{genome_code}.tar.gz` and flags the genome record as indexed in the master reference genome table, so every later batch on the same host is launched with `-x` and skips `bowtie2-build` entirely.
  - The archive is streamed straight into the SFTP connection, so a multi-GB index never needs a second copy on the local disk, and it is written under a `.part` name that is only renamed once the transfer completes.
  - Nothing is uploaded when the batch had no reference, when the genome is already indexed, when the archive is already on ERDA (the genome is still flagged), or when no complete Bowtie2 index is found in the output directory. A failure at any point is reported as a warning and never fails the batch, whose own results are already transferred by then.
  - New config keys: `SFTP_REMOTE_REFERENCE_DIR` (default `REF`), `EHI_GENOME_INDEX_BASE`, `EHI_GENOME_INDEX_TABLE`, `EHI_GENOME_INDEX_CODE`, `EHI_GENOME_INDEXED` and `EHI_GENOME_INDEXED_VALUE`.
- The drakkar failure report of a failed batch is now attached to its Airtable batch record, so the source of the error is visible from the record itself without opening a terminal. When drakkar stops after failures it writes `drakkar_<run_id>_failures.tsv` (one row per failed job, with the failure category and a detail line) into the root of the output directory; the exit trap of the generated launch script now passes that directory to `ehio set-status`, which uploads the newest report to the batch's error files attachment field along with setting the error status.
  - New config keys: `EHI_PPR_BATCH_ERROR_FILES` (set to the `error_files` field of `EHI_PPR_BATCH`), `EHI_ASB_BATCH_ERROR_FILES` and `MAG_DMB_BATCH_ERROR_FILES` (both empty — fill in a field id to enable the same for binning and quantifying).
  - `ehio set-status` takes a new `--failures-dir DIR` (and `--failures-since EPOCH`, which ignores reports left by an earlier launch of the same batch). Reports already attached under the same filename are not attached twice, and a missing report, an unconfigured field or a failed upload is reported as a warning — the batch is still flagged as failed in Airtable.

### Fixed

- The `.err` file of a failed batch no longer ends at drakkar's `subprocess.CalledProcessError` traceback with no trace of what actually failed. drakkar merges the snakemake output (including its errors) into its own stdout, so everything explaining a failure went to `{batch}.out` while `{batch}.err` — the file that is normally inspected — only got the traceback. The exit trap of the generated launch script now appends a failure report to `{batch}.err` before setting the Airtable status: the last 80 lines of `{batch}.out` plus the last 40 lines of each log file referenced there (the `log:` entries snakemake prints for a failing rule, i.e. the SLURM job logs), and the path of the full log.

## [0.4.2] - 2026-08-13

### Fixed

- `ehio scanning` passed the raw reference genome to drakkar as `-g`, which `drakkar preprocessing` does not accept (`ERROR: unrecognized arguments: -g …`). The flag is now `-r`. The indexed reference flag (`-x`) is unchanged.

### Added

- `ehio scanning` now verifies that the reference genome of a preprocessing batch can actually be downloaded (`EHI_GENOME_URL_INDEXED` / `EHI_GENOME_URL_RAW`) before launching. A broken link, or a local reference path that does not exist, is reported as a controlled error, the batch status is set to `PROCESSING_ERROR_STATUS` and the scan moves on to the next batch instead of launching a run that would fail inside drakkar.
- `ehio preprocessing --input` now verifies that every raw-read URL in `EHI_PPR_ENTRY` (`EHI_PPR_ENTRY_RAW_FILE_FORWARD` and `EHI_PPR_ENTRY_RAW_FILE_REVERSE`) can be downloaded, in addition to the existing check on local paths. Each unreachable URL is listed with its sample and the reason (e.g. `HTTP 404 Not Found`), and the command exits with a controlled error before drakkar starts. Pass `--no-url-check` to skip it.
  - Checks only fetch the headers (or the first byte) of each file, run concurrently, and check duplicate URLs once. `sftp://` links, which cannot be probed anonymously, are skipped.
- Every command now verifies the Airtable token (via `/meta/whoami`) before doing any work, so an invalid, expired or revoked token fails immediately with `Error: Airtable rejected the token (401 Unauthorized)…` instead of failing halfway through a run. The check costs one request per process, and a token without metadata scopes is still accepted.

### Changed

- Airtable request failures are now reported as controlled errors instead of raw `requests.exceptions.HTTPError` tracebacks. Each status gets an actionable message: 401 (bad token), 403 (missing scopes or base not in the token's access list), 404 (wrong base/table id in the config), 422 (field id or value does not match the schema), and 429 (rate limit). Airtable's own message is appended, and record-level failures still name the offending record and fields.
- `ehio scanning` reports explicitly when a batch's screen session was launched but its Airtable status could not be updated, so the record can be corrected manually.
- `fetch_record_by_id` no longer swallows permission and connection failures as "record not found" — only a genuine 404 returns `None`.

## [0.4.1] - 2026-06-19

### Added

- `ehio annotating --output` now uploads the unified `annotating/gene_annotations.tsv.xz` file and `profiling_genomes/checkm2/quality_report.tsv` to `Data/DMB/{batch}/`, alongside the existing `genome_taxonomy.tsv` and tree files. Missing files are skipped with a log message rather than failing.

## [0.4.0] - 2026-06-03

### Added

- `MAG_DMB_BATCH` now supports an **Annotation type** field (`MAG_DMB_BATCH_ANNOTATION_TYPE`) with single-select options `kegg`, `genes`, and `all`, controlling which drakkar annotation tier is run per batch.
  - `kegg` → `drakkar annotating --annotation-type kegg` (KEGG-only, lightest)
  - `genes` → `drakkar annotating --annotation-type genes` (all gene-level annotation)
  - `all` → `drakkar annotating --annotation-type function` (gene + cluster annotation)
- Annotation skip logic now uses a hierarchy (`kegg ⊂ genes ⊂ all`): a MAG is only re-annotated when the requested tier is higher than its current status. A MAG with `genes` status requested for `all` is upgraded via `--annotation-type clusters` (avoiding redundant gene re-annotation) using a separate `_annotation_clusters.tsv` file.
- `ehio annotating --output` now writes the annotation tier (`kegg`, `genes`, or `all`) to the `annotated` field in `MAG_ENTRY` instead of the old boolean `true`. Legacy `true` values are treated as equivalent to `all` for skip-logic purposes.
## [0.3.21] - 2026-05-26

### Fixed

- `ehio quantifying --output` now checks whether `MAG_DMB_ENTRY` records already exist for the batch before creating them. If any exist, creation is skipped and the remaining steps (SFTP transfer, `MAG_DMB_BATCH` metadata update) still run. This makes the command idempotent on Resume, preventing duplicate entry records when the batch previously failed after record creation but before completion.

## [0.3.20] - 2026-05-26

### Fixed

- `ehio annotating --input` no longer treats the string `"false"` as annotated. The `MAG_ENTRY_ANNOTATED` field is a single-select in Airtable, so Python's truthy check incorrectly flagged `"false"` as truthy and skipped all MAGs. The check now explicitly treats `"false"`, `"0"`, `"no"`, and empty as unannotated.

## [0.3.19] - 2026-05-26

### Fixed

- `ehio annotating --input` now scans the dereplicated genomes directory (`-d`) for `.fa` files as the authoritative source of MAGs to annotate, instead of deriving paths from the Airtable batch MAG list. Airtable is still queried to build the set of already-annotated MAG names (skipped unless `--rerun`), but the directory drives which genomes are actually included. This prevents an empty annotation file when all batch MAGs are already marked as annotated in Airtable from a previous batch.

## [0.3.18] - 2026-05-26

### Fixed

- Resume mode for the `quantifying` module now skips `ehio quantifying --output` (guarded by a `.qfy_output_done` sentinel file in the run directory) and `ehio annotating --input` (guarded by the annotation TSV being non-empty) in addition to the drakkar compute steps already guarded in 0.3.15. A Resume therefore only runs the steps that were not yet completed when the batch failed.

## [0.3.17] - 2026-05-26

### Fixed

- `parse_genome_taxonomy_tsv` now reads `closest_genome_ani` (numeric) for `gtdb_fastani` instead of `closest_genome_reference` (text genome accession), fixing a 422 `INVALID_VALUE_FOR_COLUMN` error on the numeric `fastani_ani` Airtable field. `gtdb_closest_ani` now reads `closest_placement_ani` accordingly.

## [0.3.16] - 2026-05-26

### Fixed

- `AirtableClient.update_records` now retries failed batch updates one record at a time and prints the offending record ID and field values to stderr before re-raising. This makes `INVALID_VALUE_FOR_COLUMN` errors actionable instead of opaque.

## [0.3.15] - 2026-05-25

### Fixed

- `ehio scan` (quantifying module, Resume mode) no longer re-runs `drakkar profiling` when the dereplicated genomes directory already exists, nor `drakkar annotating --annotation-type taxonomy` when `annotating/genome_taxonomy.tsv` already exists. Both steps are now skipped via bash existence guards (`[ -d ... ] ||` and `[ -f ... ] ||`), so a resume after a late-stage failure (e.g. during `ehio annotating --output`) goes straight to the steps that actually need retrying.

## [0.3.14] - 2026-05-25

### Fixed

- `ehio annotating --output` no longer raises a 422 error when `closest_genome_reference` is `N/A` in `genome_taxonomy.tsv`. The string `"N/A"` is now treated as missing (converted to `None` and excluded from the Airtable payload) rather than being forwarded as a literal string to a numeric field.

## [0.3.13] - 2026-05-22

### Fixed

- `ehio binning --output` no longer silently skips the MAG FASTA upload when killed during gzip compression. Files are now compressed and uploaded one at a time: each `.fa` is gzipped, transferred, and the temporary `.gz` is deleted before moving to the next file. This keeps disk usage minimal and makes partial uploads resumable — already-uploaded files are skipped on re-run via `skip_existing`.
- `ehio binning --output` no longer creates duplicate `MAG_ENTRY` records when the output step is re-run after a failure (e.g. via "Resume"). Before creating records, all genome names are checked against the existing `MAG_ENTRY` table in batches of 100; genomes already present are skipped.

### Added

- `AirtableClient.fetch_existing_values`: queries a table for which values from a given list already exist in a field, using batched `OR(...)` formulas to stay within Airtable URL limits.
## [0.3.11] - 2026-05-22

### Fixed

- MAG creation during `ehio binning --output` no longer sets the `annotated` single-select field at creation time. The field is left unset (empty) for new records — only the annotating step sets it to `"true"`. Sending any explicit value (`False` or `"false"`) was rejected by Airtable.

## [0.3.10] - 2026-05-22

### Fixed

- MAG creation during `ehio binning --output` no longer fails with `INVALID_VALUE_FOR_COLUMN` for the `annotated` field. The field is a single-select (options `"true"` / `"false"`), so the code now sends the string `"false"` on record creation instead of a Python boolean `False`.
- `ehio annotating --output` likewise sends the string `"true"` when marking a MAG as annotated, matching the single-select options.

## [0.3.8] - 2026-05-21

### Changed

- `ehio annotating --input` restores the `MAG_ENTRY_ANNOTATED` filter: MAGs already marked as annotated are skipped and the annotation file is left empty, which causes the `[ -s ]` guard in the generated script to skip `drakkar annotating --annotation-type function` gracefully (no error).
- When the batch is launched with `Rerun` status, `--rerun` is now also passed to `ehio annotating --input`, bypassing the annotated filter so all MAGs are force-reannotated.

## [0.3.7] - 2026-05-21

### Changed

- `ehio annotating --input` no longer filters MAGs by `MAG_ENTRY_ANNOTATED`. All MAGs linked to the batch are always written to the annotation paths file. drakkar's own Snakemake checkpointing skips previously-completed genomes, making the Airtable-side filter redundant and harmful (it caused an empty file whenever all MAGs had been annotated in a prior batch).
- Removed `MAG_DMB_BATCH_FORCE_ANNOTATE` config key and the associated Airtable checkbox field (`fldKLTR9hA4okSx2Z`) added in 0.3.6 — no longer needed since the annotated filter is gone entirely.

## [0.3.6] - 2026-05-21

### Fixed

- `ehio annotating --input` now correctly writes paths as `{annotation_dir}/{mag_name}` using `MAG_ENTRY_NAME` (the dereplicated genome FASTA filename). Previously the function was using `MAG_ENTRY_URL_FASTA` for paths, which pointed to the wrong location.
- Generated quantifying scripts now guard the `drakkar annotating --annotation-type function` call with `[ -s {annotation_file} ]`, so drakkar is skipped gracefully when all MAGs in the batch are already annotated (file is empty) instead of failing.

### Added

- New config key `MAG_DMB_BATCH_FORCE_ANNOTATE` (`fldKLTR9hA4okSx2Z`): a checkbox field on `MAG_DMB_BATCH`. When checked, `ehio annotating --input` ignores `MAG_ENTRY_ANNOTATED` and includes all MAGs in the batch in the annotation paths file, forcing a full functional re-annotation.

## [0.3.5] - 2026-05-05

### Added

- New config keys: `QUANTIFYING_RUNNING_STATUS` (default `"Quantifying"`), `ANNOTATING_TAXONOMY_STATUS` (default `"Annotating taxonomy"`), `ANNOTATING_FUNCTION_STATUS` (default `"Annotating function"`).

### Changed

- Generated quantifying scripts now `cd` to the output directory immediately after `mkdir -p`, ensuring drakkar always runs from `DMB/{batch}/` regardless of where the screen session was launched from.
- Quantifying batch status now transitions through explicit stages: `Quantifying` (script start) → `Annotating taxonomy` (after `ehio quantifying --output`) → `Annotating function` (after taxonomy annotation) → `Done` (after `ehio annotating --output`). Inline `ehio set-status` calls in the generated script drive these transitions.
- `ehio annotating --output` now marks the batch status to `Done` (`PROCESSING_DONE_STATUS`) at the end.
- All generated scripts (`cd` fix) now apply to preprocessing and binning modules too.

## [0.3.4] - 2026-05-05

### Added

- `ehio annotating` subcommand with `--input` and `--output` modes.
  - `--input`: fetches linked MAG records for the batch, skips any where `MAG_ENTRY_ANNOTATED` is already `true`, and writes the remaining genome paths (one per line) to `--annotation-file`. Accepts `--annotation-dir` to locate the dereplicated FASTA files.
  - `--output`: parses `annotating/genome_taxonomy.tsv` (GTDB-Tk classification per genome), per-genome annotation TSVs from `annotating/final/`, and uploads taxonomy/tree files to `DMB/{batch}/` and compressed per-genome TSVs to `ANN/{batch}/` via SFTP. Updates `MAG_ENTRY` in Airtable with taxonomy ranks, GTDB closest-genome metadata, coding density, gene counts, and sets `MAG_ENTRY_ANNOTATED = true` for each processed genome.
- New metadata parsers in `ehio.metadata`: `parse_genome_taxonomy_tsv`, `_parse_gtdb_classification`, `parse_annotation_tsv`.
- New config keys: `MAG_ENTRY_DOMAIN`, `MAG_ENTRY_PHYLUM`, `MAG_ENTRY_CLASS`, `MAG_ENTRY_ORDER`, `MAG_ENTRY_FAMILY`, `MAG_ENTRY_GENUS`, `MAG_ENTRY_SPECIES`, `MAG_ENTRY_GTDB_FASTANI`, `MAG_ENTRY_GTDB_CLOSEST_ANI`, `MAG_ENTRY_GTDB_CLOSEST_AF`, `MAG_ENTRY_CODING_DENSITY`, `MAG_ENTRY_GENES_NUMBER`, `MAG_ENTRY_GENES_NUMBER_UNANNOTATED`, `MAG_ENTRY_GENES_KEGG_NUMBER`, `MAG_ENTRY_ANNOTATED`.

### Changed

- Generated quantifying scripts now include two `drakkar annotating` steps after `ehio quantifying --output`: taxonomy annotation (`--annotation-type taxonomy`, always runs) followed by functional annotation (`--annotation-type function`, only for unannotated MAGs), with `ehio annotating --input` in between to build the filtered genome paths file. `ehio annotating --output` runs last to upload results and update Airtable.
- `ehio binning --output` now sets `MAG_ENTRY_ANNOTATED = false` when creating new `MAG_ENTRY` records, marking freshly binned genomes as not yet functionally annotated.

## [0.3.3] - 2026-05-04

### Changed

- Quantifying output now creates new `MAG_DMB_ENTRY` records instead of updating pre-existing ones. Each record is linked to the batch (`MAG_DMB_ENTRY_BATCH`) and its corresponding PPR record (`MAG_DMB_ENTRY_PPR`), with `MAG_DMB_ENTRY_MAPPING_RATE` populated from `profiling_genomes.tsv`.

## [0.3.2] - 2026-05-04

### Added

- `parse_profiling_genomes_tsv`: reads `profiling_genomes.tsv` and extracts `mapping_percentage` per sample → `MAG_DMB_ENTRY_MAPPING_RATE`.
- `parse_dereplicating_tsv`: reads `dereplicating.tsv` and extracts `output_bin_number` → `MAG_DMB_BATCH_DEREP_MAGS`.

### Changed

- Quantifying output now locates drakkar results under `profiling_genomes/final/` (was `profiling/final/`).
- `counts.tsv` and `bases.tsv` are gzipped and renamed to `{batch}_counts.tsv.gz` / `{batch}_bases.tsv.gz` before transfer to `DMB/{batch}/`; only these two files are uploaded (whole-directory upload removed).
- Batch-level `MAG_DMB_BATCH_DEREP_MAGS` and per-entry `MAG_DMB_ENTRY_MAPPING_RATE` are now populated from drakkar summary TSVs instead of flagstat files.

## [0.3.1] - 2026-05-04

### Changed

- Reads for the quantifying input are now sourced from `MAG_PPR` (via `MAG_DMB_BATCH_LIST_PPR`) instead of `MAG_DMB_ENTRY`. Sample name comes from `MAG_PPR_EHI`; reads from `MAG_PPR_READS1` / `MAG_PPR_READS2`.

## [0.3.0] - 2026-05-04

### Changed

- `ehio quantifying --input` now fetches MAG records by linked IDs from `MAG_DMB_BATCH_LIST_MAGS` and entry records by linked IDs from `MAG_DMB_BATCH_LIST_ENTRY`, replacing the formula-based entry scan.
- Output files renamed: `{batch}_mags.tsv` (MAG URLs, no header), `{batch}_reads.tsv` (sample/rawreads1/rawreads2), `{batch}_quality.tsv` (genome/completeness/contamination).
- `drakkar profiling` command now includes `-a {ani_threshold}` (from `MAG_DMB_BATCH_ANI`), `-t {profiling_type}` (from `MAG_DMB_BATCH_TYPE`, lowercased), and `-q {quality_file}`.

### Added

- New `write_quality_file` helper in `drakkar.py` writes the MAG quality TSV from `MAG_ENTRY_NAME`, `MAG_ENTRY_CHECKM_COMPLETENESS`, `MAG_ENTRY_CHECKM_CONTAMINATION`.

## [0.2.17] - 2026-05-03

### Changed

- `MAG_ENTRY_NAME` now stores the genome filename with its `.fa` extension (e.g. `EHA05803_bin_2253.fa`).
- FASTA files are compressed to `.fa.gz` before uploading to `MAG/{batch}/`; temporary `.gz` files are removed after transfer.

## [0.2.16] - 2026-05-03

### Fixed

- `MAG_ENTRY_URL_FASTA` (`MAG_url`) is no longer written during record creation — it is computed by Airtable automatically.

### Added

- Assembly code (the prefix before `_bin_` in the genome filename, e.g. `EHA05803`) is now written to `MAG_ENTRY_ASSEMBLY` for each created MAG record.

## [0.2.15] - 2026-05-03

### Fixed

- `MAG_ENTRY_CODE` (the auto-number primary key "ID" in Airtable) is no longer written during record creation. The genome filename (without extension) is now stored in `MAG_ENTRY_NAME` instead, which is a writable text field.

## [0.2.14] - 2026-05-03

### Changed

- Removed `score` from `BIN_METRIC_KEYS` and dropped `MAG_ENTRY_SCORE` from config. The Binette score is no longer written to Airtable.

## [0.2.13] - 2026-05-03

### Fixed

- MAG FASTA files are now uploaded flat to `{SFTP_REMOTE_BASE}/MAG/{batch}/EHA05803_bin_2253.fa` instead of into a per-assembly subdirectory. The `MAG_ENTRY_URL_FASTA` values written to Airtable reflect this flat layout.

## [0.2.12] - 2026-05-03

### Added

- `ehio binning --output` now reads `cataloging/final/all_bin_metadata.csv` and creates one `MAG_ENTRY` record per bin in Airtable (`MAG_BASE`), populating: code (genome filename without extension), completeness, contamination, score, size, N50, contig count, and the remote FASTA URL.
- FASTA files listed in `cataloging/final/all_bin_paths.txt` are uploaded to `{SFTP_REMOTE_BASE}/MAG/{batch}/` preserving the assembly subdirectory (e.g. `.../MAG/ABB0650/EHA05803/EHA05803_bin_2253.fa`). The remote URL is written into `MAG_ENTRY_URL_FASTA` at record-creation time.
- New config key `MAG_ENTRY_SCORE` for the Binette composite score field (leave empty to skip).
- `AirtableClient.create_records`: new method for batch-creating records via `batch_create`.

## [0.2.11] - 2026-05-03

### Changed

- `ehio binning --output` now uses per-sample mapping rates from the `sample_mapping_rates` column of `cataloging.tsv` (e.g. `EHI00001:1.96;EHI00002:34.75`) instead of the assembly-level `mapping_rate_percent`. Each entry in Airtable and each row in the output TSV receives its own mapping rate.
- Binning output TSV now includes an `assembly` column (second column, after `sample`) containing the assembly code. For individual assemblies each sample has a unique code; for co-assemblies all members share the same code.

## [0.2.10] - 2026-05-03

### Added

- "Resume" batch status: when a batch is set to `SCANNING_RESUME_STATUS` (default `"Resume"`), the generated script skips the `ehio <module> --input` step and runs drakkar directly against the existing input TSV, then runs `ehio <module> --output` as normal. Useful when drakkar stopped mid-run and the input files are already in place.

## [0.2.9] - 2026-05-03

### Fixed

- `ehio binning --output` now correctly reads `cataloging.tsv` using the `assembly` column as the key (previously it looked for a `sample` column, so all metrics were empty).
- Column names from drakkar's `cataloging.tsv` (`assembly_total_length`, `assembly_N50`, `assembly_L50`, `assembly_contigs`, `assembly_largest_contig`, `mapping_rate_percent`, `final_bins`) are now mapped to ehio's metric keys (`assembly_length`, `assembly_n50`, `assembly_l50`, `assembly_contigs_number`, `assembly_contigs_largest`, `assembly_mapping_rate`, `bins_number`).
- The binning `_output.tsv` now contains one row per sample (EHI number) rather than one row per assembly code, so co-assemblies produce the correct number of rows.

## [0.2.8] - 2026-05-03

### Added

- `--rerun` flag for `ehio preprocessing/binning/quantifying --output`: when set, the remote archive directory is deleted via SFTP before uploading the new output files, replacing the previous run's data cleanly.


### Changed

- `ehio binning --input` now writes an `assembly` column (from `EHI_ASB_ENTRY_ASSEMBLY_CODE`) to the drakkar sample TSV. Drakkar infers co-assembly vs individual assembly automatically from rows that share the same `assembly` value, replacing the old `-m individual` / `-m all` CLI flag.
- `ehio binning --output` now looks up cataloging metrics by `EHI_ASB_ENTRY_ASSEMBLY_CODE` rather than entry code, so co-assembly metrics are correctly applied to all entries sharing the same assembly.
- Generated binning scripts no longer pass `-m` to `drakkar cataloging`.
- `write_sample_file` accepts an optional `assembly_field` parameter; when supplied it adds an `assembly` column as the second column in the TSV.

## [0.2.6] - 2026-05-02

### Changed

- `ehio preprocessing --output` now reads metrics from the drakkar-generated `preprocessing.tsv` (at the root of the output directory) instead of parsing individual per-sample output files. This fixes missing `metagenomic_reads`, `metagenomic_bases`, `host_reads`, and `host_bases` values that arose because the source files are declared `temp()` in snakemake and deleted after the pipeline run.
- `ehio binning --output` likewise reads from `cataloging.tsv` instead of per-sample QUAST/flagstat/DAS_Tool files.
- `write_output_tsv` now uses `host_reads`/`host_bases` from the metrics dict directly when available, falling back to derivation only if absent.

### Added

- `parse_drakkar_stats_tsv`: new function that reads any drakkar summary TSV into a `{sample: metrics}` dict, handling `NA`/empty cells as `None` and coercing numeric strings to `int` or `float`.
- `host_reads` and `host_bases` added to `PREPROCESSING_METRIC_KEYS` and config (`EHI_PPR_ENTRY_HOST_READS`, `EHI_PPR_ENTRY_HOST_BASES`).

## [0.2.5] - 2026-05-02

### Added

- `ehio scanning` now reads `EHI_PPR_BATCH_BOOST_TIME` / `EHI_PPR_BATCH_BOOST_MEMORY` (and the homologous `EHI_ASB_*` and `MAG_DMB_*` keys) from each batch record and passes `--time-multiplier` and `--memory-multiplier` to the corresponding drakkar command. Values of 1 or absent are omitted (default drakkar behaviour).

## [0.2.4] - 2026-05-02

### Fixed

- `ehio binning --input` now uses `EHI_ASB_ENTRY_EHI_NUMBER` as the sample name in the input TSV instead of `EHI_ASB_ENTRY_CODE`.
- `__version__` is now read from package metadata via `importlib.metadata` instead of being hardcoded, so `ehio --version` always reflects the installed version.

### Changed

- Generated batch scripts now use an `EXIT` trap with a success sentinel (`_EHIO_SUCCESS`) instead of an `ERR` trap. `_EHIO_SUCCESS=1` is set only after `ehio --output` completes; any earlier exit (snakemake failure, SIGTERM, or unexpected screen-session termination) triggers `ehio set-status --status Error` in Airtable.

## [0.2.3] - 2026-05-01

### Added

- `ehio scanning` now reads `EHI_ASB_BATCH_TYPE` from each binning batch record and passes `-m individual` or `-m all` to `drakkar cataloging` accordingly. Airtable values `"Individual"` and `"Coassembly"` (case-insensitive) are supported; anything other than a co-assembly variant defaults to `individual`.

## [0.2.2] - 2026-05-01

### Changed

- `ehio preprocessing --output` now transfers files flat (no subdirectories) to the remote archive. Only the renamed `.fq.gz`, `.bam`, `_cond.tsv`, and `{batch}_output.tsv` files are uploaded; the full `preprocessing/` directory tree is no longer mirrored.
- `SFTPTransfer.upload_flat`: new method that uploads a list of files directly into a remote directory without preserving any local subdirectory structure.

## [0.2.1] - 2026-05-01

### Added

- `ehio preprocessing --output` now renames output files to EHI-number-based names before archiving: `{code}.bam` → `{ehi}_G.bam`, `{code}_1.fq.gz` → `{ehi}_M_1.fq.gz`, `{code}_2.fq.gz` → `{ehi}_M_2.fq.gz`, `{code}_cond.tsv` → `{ehi}_cond.tsv`. The `sample` column in `{batch}_output.tsv` also uses the EHI number.
- `ehio preprocessing --input`, `ehio binning --input`, and `ehio quantifying --input` now verify that all local input file paths exist before returning. Remote URLs are skipped. If any file is missing, each path is reported as a warning and the command exits with an error before a screen session can be launched.
- `ehio stop` now requires `--module` and accepts `--airtable-token`. Before killing the screen session it connects to Airtable and sets the batch status to `SCANNING_STOPPED_STATUS` (default `"Stopped"`).
- Config key added: `SCANNING_STOPPED_STATUS` (default `"Stopped"`).

## [0.2.0] - 2026-05-01

### Added

- `ehio binning --output`: collects assembly/binning QC metrics (QUAST, samtools flagstat, Binette bin count), writes `{batch}_output.tsv`, updates `EHI_ASB_ENTRY` in Airtable, transfers `cataloging/final/` via SFTP, logs ehio/drakkar versions to the batch record, and sets status to `Done`.
- `ehio quantifying --output`: collects per-sample mapping rates (samtools flagstat), writes `{batch}_output.tsv`, updates `MAG_DMB_ENTRY`, transfers `profiling/final/` via SFTP, and marks the batch `Done`.
- Generated scripts for binning and quantifying now include `ehio binning/quantifying --output` after the drakkar call, mirroring preprocessing.
- `ehio quantifying --input` now fetches the bins file from MAG records linked via `MAG_DMB_BATCH_LIST_MAGS` → `MAG_ENTRY_URL_FASTA` instead of expecting a bins field on each entry.
- `ehio stop --batch XXXXX`: kills the screen session for a running batch.
- `ehio remove --module MODULE --batch XXXXX`: deletes the output directory without touching `RUN/{batch}`.
- Config keys added: `EHI_ASB_BATCH_EHIO_VERSION`, `EHI_ASB_BATCH_DRAKKAR_VERSION`, `MAG_DMB_BATCH_EHIO_VERSION`, `MAG_DMB_BATCH_DRAKKAR_VERSION`, `MAG_DMB_BATCH_LIST_MAGS`, `MAG_ENTRY_URL_FASTA`.
- Preprocessing SFTP transfer now uploads `.bam`, `.fq.gz`, `_cond.tsv` (SingleM condensed profile), and `_output.tsv` from the full `preprocessing/` tree, excluding intermediate files (`.hostbases`, `.hostreads`, `.metareads`, `.metabases`).

### Fixed

- Nonpareil file path corrected from `{sample}_nonpareil.tsv` to `{sample}_np.tsv` (actual drakkar output name).
- Nonpareil column `LR*` corrected to `LRstar` (actual column name in drakkar's `nonpareil_stats.R` output).
- Binning metadata collection now uses correct drakkar cataloging output paths: `cataloging/quast/{sample}/report.tsv`, `cataloging/bowtie2/{sample}/{sample}.flagstat.txt`, and `cataloging/final/{sample}.tsv` for bin counts.

## [0.1.22] - 2026-05-01

### Added

- `ehio binning --output`: mirrors preprocessing output — collects assembly/binning QC metrics (QUAST, DAS_Tool, flagstat), writes `{batch}_output.tsv` to `RUN/{batch}/`, updates `EHI_ASB_ENTRY` in Airtable, transfers `cataloging/final/` via SFTP, logs ehio/drakkar versions to the batch record, and sets status to `Done`.
- `ehio quantifying --output`: same structure — collects per-sample mapping rates from samtools flagstat, writes `{batch}_output.tsv`, updates `MAG_DMB_ENTRY`, transfers `profiling/final/` via SFTP, and marks the batch `Done`.
- Generated scripts for binning and quantifying now include `ehio binning/quantifying --output` after the drakkar call, matching preprocessing.
- `ehio quantifying --input` now fetches the bins file from MAG records linked via `MAG_DMB_BATCH_LIST_MAGS` → `MAG_ENTRY_URL_FASTA`, rather than expecting a bins field on each entry.
- Config keys `EHI_ASB_BATCH_EHIO_VERSION`, `EHI_ASB_BATCH_DRAKKAR_VERSION`, `MAG_DMB_BATCH_EHIO_VERSION`, `MAG_DMB_BATCH_DRAKKAR_VERSION`, `MAG_DMB_BATCH_LIST_MAGS`, `MAG_ENTRY_URL_FASTA` added.

### Fixed

- Nonpareil file path corrected from `{sample}_nonpareil.tsv` to `{sample}_np.tsv` (actual drakkar output name).
- Nonpareil column `LR*` corrected to `LRstar` (actual column name in drakkar's `nonpareil_stats.R` output).
- Preprocessing SFTP transfer now only uploads `.bam`, `.fq.gz`, and `_output.tsv` files, excluding intermediate files such as `.hostbases`, `.hostreads`, `.metareads`, and `.metabases`.
## [0.1.21] - 2026-04-30

### Added

- `ehio stop --batch XXXXX`: sends a quit signal to the screen session named after the batch, stopping an ongoing job.
- `ehio remove --module MODULE --batch XXXXX`: deletes the output directory (`PPR/ASB/DMB/{batch}`) for the given module without touching the `RUN/{batch}` directory (scripts and logs).
## [0.1.20] - 2026-04-30

### Added

- `DRAKKAR_PPR_FRACTION` config key (default `true`): passes `--fraction` to `drakkar preprocessing` to run SingleM microbial fraction estimation.
- `DRAKKAR_PPR_NONPAREIL` config key (default `true`): passes `--nonpareil` to `drakkar preprocessing` to run Nonpareil coverage estimation.

### Fixed

- Drakkar version stored in Airtable now contains only the version number (e.g. `1.2.1`) instead of the full `drakkar 1.2.1` string.
- `.out` and `.err` log files in `RUN/{batch}/` now include a `=== YYYY-MM-DD HH:MM:SS ===` timestamp separator at the start of each attempt, making it easy to distinguish output from successive runs.
## [0.1.19] - 2026-04-30

### Added

- `ehio preprocessing --output` writes a per-sample summary TSV to `RUN/{batch}/{batch}_output.tsv`. The file includes all QC metrics plus derived `host_reads` and `host_bases` columns (`reads_post_fastp − metagenomic_reads/bases`). The TSV is copied into `preprocessing/final/` before upload so it is transferred to the remote archive alongside the `.fq.gz` and `.bam` files.
- `CLEANUP_OUTPUT_DIR` config key (default `true`): after a successful transfer, the local output directory (`PPR/{batch}`) is deleted. Only `RUN/{batch}` (containing the `.sh`, `.tsv`, `.out`, `.err`, and `_output.tsv` files) is retained.
## [0.1.18] - 2026-04-30

### Changed

- File transfer in `ehio preprocessing --output` now uses `paramiko` (already a declared pip dependency) instead of `lftp`, removing the requirement for lftp to be installed on the system.
- `launch_screen` now forwards `AIRTABLE_TOKEN` into the screen session's environment when the token was supplied via `--airtable-token`, so the generated script's `ehio preprocessing --input` and `--output` calls inherit it without requiring it to be pre-exported in the shell.
## [0.1.17] - 2026-04-30

### Added

- `SCANNING_RESUME_STATUS` config key (default `"Resume"`): behaves identically to `"Ready"` — Snakemake resumes from its checkpoint. Intended as a human-readable signal in Airtable that an error was fixed.
- `SCANNING_RERUN_STATUS` config key (default `"Rerun"`): deletes both the run directory and the output directory before relaunching, forcing a full clean restart from scratch.
## [0.1.16] - 2026-04-30

### Added

- `ehio preprocessing --output` now writes the ehio version (`EHI_PPR_BATCH_EHIO_VERSION`) and drakkar version (`EHI_PPR_BATCH_DRAKKAR_VERSION`) to the batch record alongside the `Done` status. The drakkar version is retrieved via `conda run` using the same `DRAKKAR_CONDA_ENV` path configured for the workflow.
## [0.1.15] - 2026-04-30

### Changed

- Generated preprocessing scripts now include `ehio preprocessing --output -b {batch} -l {output_dir}` after the drakkar call, so Airtable logging and SFTP transfer run automatically. If the output step fails, resetting the batch to `Ready` and re-scanning is safe — drakkar resumes via its `.snakemake` checkpoint and completes instantly, then the output step retries.
## [0.1.14] - 2026-04-30

### Fixed

- `DRAKKAR_CONDA_ENV` paths (starting with `/`, `~`, or `.`) now use `conda run -p` instead of `conda run -n`, avoiding the `CondaValueError: Invalid environment name` error when a full path is specified.
## [0.1.13] - 2026-04-30

### Added

- `EHIO_CONDA_ENV` config key: if set, generated scripts source conda and activate the named environment at startup, ensuring `ehio` (including the ERR trap's `ehio set-status`) is available in the screen session.
- `DRAKKAR_CONDA_ENV` now invokes drakkar via `conda run -n <env>` rather than activating the environment, so the ehio environment stays active for the error trap throughout the script.
## [0.1.12] - 2026-04-30

### Changed

- `scripts/release.py` now stages all tracked modifications with `git add -u` instead of only the three version-metadata files, so source code changes are always included in the release commit.
## [0.1.11] - 2026-04-30

### Added

- `DRAKKAR_CONDA_ENV` config key: if set, generated `{batch}.sh` scripts source the conda profile and activate the named environment before running `ehio` or `drakkar`, so screen sessions launched from a plain shell can still find the drakkar command.
## [0.1.10] - 2026-04-30

### Changed

- Generated `{batch}.sh` scripts now redirect stdout to `{batch}.out` and stderr to `{batch}.err` in the run directory, so failures are captured even when the screen session exits immediately.
## [0.1.9] - 2026-04-30

### Changed

- `scan_module` now always prints the resolved reference flag (or `(no reference)`) for every preprocessing batch regardless of `--verbose`, making it immediately visible in standard scan output whether the flag was resolved or not.
## [0.1.8] - 2026-04-30

### Fixed

- Reference genome resolution now handles both a "Link to another record" field (returns a `rec...` ID, fetched directly) and a plain text/formula field containing a genome code such as `G0001` (looked up by `EHI_GENOME_CODE`). Previously, only linked-record IDs were supported and a genome code silently produced no flag.
## [0.1.7] - 2026-04-30

### Changed

- Reference genome lookup now uses `EHI_GENOME` (synced table inside `EHI_BASE`) instead of the separate `GENOME_BASE` database. Config keys updated: `GENOME_BASE`/`GENOME_ENTRY`/`GENOME_ENTRY_URL_INDEXED`/`GENOME_ENTRY_URL_RAW` → `EHI_BASE`/`EHI_GENOME`/`EHI_GENOME_URL_INDEXED`/`EHI_GENOME_URL_RAW`.
- `ehio scanning --dry-run -v` now prints step-by-step diagnostics for reference genome resolution, with explicit warnings when the linked record ID, genome record, or URL fields cannot be resolved.
## [0.1.6] - 2026-04-30

### Changed

- Reference genome resolution for preprocessing is now performed at scan time (when the batch record is already fetched) and the flag is hardwired directly into the generated `{batch}.sh` script as `-x <url>` (indexed tarball) or `-g <url>` (raw fasta). Removes the `{batch}_ref.env` file, the `source` call, and `$DRAKKAR_REF_FLAG` indirection introduced in 0.1.5.

## [0.1.5] - 2026-04-30

### Added

- `ehio preprocessing --input` now accepts `--ref-flag-file PATH` and writes a bash-sourceable env file (`DRAKKAR_REF_FLAG=...`) containing the resolved drakkar reference flag: `-x <url>` if the genome entry has an indexed tarball (`GENOME_ENTRY_URL_INDEXED`), `-g <url>` if only the raw fasta is available (`GENOME_ENTRY_URL_RAW`), or an empty string if no reference is configured.
- Generated `{batch}.sh` preprocessing scripts now source the `{batch}_ref.env` file produced by `ehio preprocessing --input` and pass `$DRAKKAR_REF_FLAG` to `drakkar preprocessing`, enabling transparent use of both raw (`-g`) and indexed (`-x`) reference genomes.

### Changed

- `write_sample_file` no longer accepts a `reference` parameter or writes a `reference` column to the sample TSV. The reference genome is now communicated to drakkar via a CLI flag (`-g`/`-x`) in the generated script rather than as a per-row TSV value.
## [0.1.4] - 2026-04-30

### Added

- `ehio update` command: reinstalls ehio from GitHub using `pip install --force-reinstall git+<repo>`. Accepts `--repo` to target a fork or branch.
## [0.1.3] - 2026-04-30

### Fixed

- `write_sample_file` now writes columns `rawreads1`/`rawreads2` (was `reads1`/`reads2`) to match the drakkar input spec.
- `write_sample_file` now unwraps single-element lists in URL fields returned by the Airtable API, writing a plain URL string instead of a Python list literal.
## [0.1.2] - 2026-04-30

### Fixed

- `fetch_batch_and_entries` now uses the batch code (primary field value) in the `FIND`+`ARRAYJOIN` formula instead of the internal Airtable record ID. Airtable formulas expand linked-record fields to their primary field values, so the previous `recXXX`-based formula always returned zero entries.

## [0.1.1] - 2026-04-29

### Added

- **Preprocessing module end-to-end wiring**: `ehio preprocessing --input` fetches batch and entry records from Airtable and writes a `{batch}.tsv` input file; `ehio preprocessing --output` parses QC metrics, updates entry records in Airtable, uploads data via lftp, and sets the batch status to `Done`.
- **Metadata parsers** (`ehio.metadata`): `parse_fastp` (reads/bases pre- and post-filtering, adapter-trimmed counts), `parse_host_removal` (metagenomic reads/bases from `.metareads`/`.metabases` files), `parse_singlem_mf` (microbial fraction from SingleM TSV), `parse_nonpareil` (coverage, diversity, and model metrics — optional).
- **Bash script generation with ERR trap**: `scan_module` writes a `{batch}.sh` script into `RUN_BASE/{batch}/` containing `set -euo pipefail` and a `trap _on_error ERR` that calls `ehio set-status` on any drakkar failure.
- **`ehio set-status` CLI command**: sets the Airtable batch status to an arbitrary value; used by the ERR trap in generated scripts and callable directly.
- **HPC directory structure**: data output written to `{PPR|ASB|DMB}_OUTPUT_BASE/{batch}`, drakkar jobs launched from `RUN_BASE/{batch}` (input TSVs, logs, and `.snakemake` state kept separate from output data).
- **Batch status lifecycle**: `Ready` → `Running` (on launch) → `Done` (on successful output) / `Error` (on drakkar failure); all status strings are configurable in `config.yaml`.
- **lftp bulk transfer** (`ehio.transfer.upload_with_lftp`): mirrors a local directory to a remote SFTP path using `mirror --reverse`; remote base is `SFTP_REMOTE_BASE/{PPR|ASB|MAG|DMB}/{batch}`.
- **Dry-run generates artefacts**: `ehio scanning --dry-run` writes the `.sh` script and calls `ehio {module} --input` to generate the input TSV without launching a screen session or updating Airtable.
- **`fetch_batch_and_entries`** in `AirtableClient`: fetches a batch record and all linked entry records using a `FIND("{recID}", ARRAYJOIN({fldXXX}))` formula, compatible with `use_field_ids=True`.
- **`fetch_pending_batches`** in `AirtableClient`: queries a batch table for records matching a given status field value.
- **Test suite**: `tests/test_airtable.py`, `tests/test_drakkar.py`, `tests/test_metadata.py`, and `tests/test_scanning.py` covering formula construction, TSV generation, QC metric parsing, and bash script content.

### Changed

- `AirtableClient` now initialises `pyairtable.Api` with `use_field_ids=True`; all Airtable field names in config must use `fldXXX` IDs.
- `write_sample_file` in `ehio.drakkar` accepts `reference: str | None` (a single batch-level reference genome URL) instead of a per-sample field name.
- Input TSV is named `{batch_code}.tsv` instead of `samples.tsv` to make artefacts easier to identify per batch.
- `scan_module` writes a `.sh` script file and runs `bash {script}` in the screen session instead of building an inline one-liner command.
