# Sources for `seed-data.json`

This document records where the reference package and probe set values in `seed-data.json` come from. All sources were checked on 2026-12-02.

## Reference packages

The list of packages comes from `db/migrations/0013_chromium-dataset.up.sql` at cellnoor commit [`9c58d40`](https://github.com/TheJacksonLaboratory/cellnoor/blob/9c58d405bb48eeb51aaa2639d10efe91d6d7ae61/db/migrations/0013_chromium-dataset.up.sql). It also includes the three `2020-A` packages in the Cell Ranger build notes (see below): `refdata-gex-GRCh38-2020-A`, `refdata-gex-mm10-2020-A` and `refdata-gex-GRCh38_and_mm10-2020-A`. It also includes `refdata-cellranger-arc-GRCh38-2020-A`, which the GRCh38 2020-A script in the ARC build notes builds: that script sets `version="2020-A"`.

10x Genomics publishes the build scripts of the gex and ARC packages:

- "The Cell Ranger build notes": [build notes for Cell Ranger reference packages](https://www.10xgenomics.com/support/software/cell-ranger/downloads/cr-ref-build-steps). Each `refdata-gex` script gives the genome name passed to `cellranger mkref --genome`, the FASTA URL and the GTF URL.
- "The ARC build notes": [build notes for Cell Ranger ARC reference packages](https://www.10xgenomics.com/support/software/cell-ranger-arc/downloads/ref-build-steps). Each script gives `genome`, `fasta_url`, `gtf_url` and `motifs_url`.

`seed-data.json` has no `reference_json`. `seed.ts` reads it at run time from the package's `reference_json_path`, or, for packages without one, from `/sc/service/pipelines/references/10x*/<name>/reference.json`.

### Copied from cellnoor's test fixtures

These three entries are cellnoor's fixtures in `crates/cellnoor-api/src/handlers/reference_packages/test-data/` (at commit `bef68d7`), without `reference_json`. That directory's `README.md` gives the source of each value.

- `refdata-gex-GRCh38_and_GRCm39-2024-A`
- `refdata-cellranger-vdj-GRCh38-alts-ensembl-7.1.0`
- `refdata-cellranger-arc-GRCh38-2024-A`

### Download URLs

Each `download_url` is `https://cf.10xgenomics.com/supp/<folder>/<name>.tar.gz`, where `<folder>` is `cell-exp`, `cell-vdj` or `cell-arc`. Each returned HTTP 200.

The one exception is `refdata-gex-GRCh38_and_mm10-2020-A`. 10x distributes it as `refdata-gex-GRCh38-and-mm10-2020-A`, the name of both its tarball and the top-level directory inside it, so that is the name in its `download_url`. The `_and_` URL returns HTTP 403. The production server stores the package as `refdata-gex-GRCh38_and_mm10-2020-A`, and `name` uses that spelling. `seed.ts` finds `reference.json` by `name`, and datasets are matched to packages by the directory name in their reference path.

### Genome names and annotations

`genomes[*].name`, `annotation_source` and `annotation_release` come from each package's `reference.json`. For the 2020-A ARC packages, that file was read on the production server under `/sc/service/pipelines/references/10x-arc/`. For the others, it was extracted from the tarball at the package's `download_url`. For the gex and ARC packages, the genome name and GTF URL in the build notes agree.

| Package                                            | `genomes` in `reference.json` | `input_gtf_files` in `reference.json`                    | `annotation_source` | `annotation_release` |
| -------------------------------------------------- | ----------------------------- | -------------------------------------------------------- | ------------------- | -------------------- |
| `refdata-gex-GRCh38-2024-A`                        | `GRCh38`                      | `gencode.v44.primary_assembly.annotation.gtf.filtered`   | `GENCODE`           | `44`                 |
| `refdata-gex-GRCm39-2024-A`                        | `GRCm39`                      | `gencode.vM33.primary_assembly.annotation.gtf.filtered`  | `GENCODE`           | `M33`                |
| `refdata-gex-mRatBN7-2-2024-A`                     | `mRatBN7-2`                   | `Rattus_norvegicus.mRatBN7.2.110.filtered.gtf`           | `Ensembl`           | `110`                |
| `refdata-cellranger-vdj-GRCm38-alts-ensembl-7.0.0` | `vdj_GRCm38_alts_ensembl`     | `release-94/gtf/mus_musculus/Mus_musculus.GRCm38.94.gtf` | `Ensembl`           | `94`                 |
| `refdata-cellranger-arc-GRCm39-2024-A`             | `GRCm39`                      | `gencode.vM33.primary_assembly.annotation.gtf.filtered`  | `GENCODE`           | `M33`                |
| `refdata-cellranger-arc-GRCh38-2020-A-2.0.0`       | `GRCh38`                      | `gencode.v32.primary_assembly.annotation.gtf.filtered`   | `GENCODE`           | `32`                 |
| `refdata-cellranger-arc-mm10-2020-A-2.0.0`         | `mm10`                        | `gencode.vM23.primary_assembly.annotation.gtf.filtered`  | `GENCODE`           | `M23`                |

For the three gex 2020-A packages and `refdata-cellranger-arc-GRCh38-2020-A`, `reference.json` was not read. Their genome names come from the build notes: `genome` in the single-genome scripts, and `human_genome` then `mouse_genome` (the order they are passed to `mkref`) in the combined script. Their annotations come from the `gtf_url`s there.

| Package                                | Genome names     | GTF                                               | `annotation_source` | `annotation_release` |
| -------------------------------------- | ---------------- | ------------------------------------------------- | ------------------- | -------------------- |
| `refdata-gex-GRCh38-2020-A`            | `GRCh38`         | `gencode.v32.primary_assembly.annotation.gtf.gz`  | `GENCODE`           | `32`                 |
| `refdata-gex-mm10-2020-A`              | `mm10`           | `gencode.vM23.primary_assembly.annotation.gtf.gz` | `GENCODE`           | `M23`                |
| `refdata-gex-GRCh38_and_mm10-2020-A`   | `GRCh38`, `mm10` | `gencode.v32...` and `gencode.vM23...`            | `GENCODE`           | `32`, `M23`          |
| `refdata-cellranger-arc-GRCh38-2020-A` | `GRCh38`         | `gencode.v32.primary_assembly.annotation.gtf.gz`  | `GENCODE`           | `32`                 |

### Assemblies

`reference.json` does not name the assembly. The assembly name and accession are the ones Ensembl used in the release the FASTA came from.

| Package                                            | FASTA source                                                                              | `assembly_name`           | `assembly_accession`                  | Source for the assembly                                                                                                                                                          |
| -------------------------------------------------- | ----------------------------------------------------------------------------------------- | ------------------------- | ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `refdata-gex-GRCh38-2024-A`                        | Ensembl 109 (`fasta_url` in the Cell Ranger build notes)                                  | `GRCh38.p13`              | `GCA_000001405.28`                    | [Ensembl release 109 species table](https://ftp.ensembl.org/pub/release-109/species_EnsemblVertebrates.txt)                                                                      |
| `refdata-gex-GRCm39-2024-A`                        | Ensembl 110 (`fasta_url` in the Cell Ranger build notes)                                  | `GRCm39`                  | `GCA_000001635.9`                     | [Ensembl release 110 species table](https://ftp.ensembl.org/pub/release-110/species_EnsemblVertebrates.txt)                                                                      |
| `refdata-gex-mRatBN7-2-2024-A`                     | Ensembl 110 (FASTA URL in the Cell Ranger build notes)                                    | `mRatBN7.2`               | `GCA_015227675.2`                     | [Ensembl release 110 species table](https://ftp.ensembl.org/pub/release-110/species_EnsemblVertebrates.txt)                                                                      |
| `refdata-gex-GRCh38-2020-A`                        | Ensembl 98 (`fasta_url` in the Cell Ranger build notes)                                   | `GRCh38.p13`              | `GCA_000001405.28`                    | [Ensembl release 98 species table](https://ftp.ensembl.org/pub/release-98/species_EnsemblVertebrates.txt)                                                                        |
| `refdata-gex-mm10-2020-A`                          | Ensembl 98 GRCm38 (`fasta_url` in the Cell Ranger build notes)                            | `GRCm38.p6`               | `GCA_000001635.8`                     | [Ensembl release 98 species table](https://ftp.ensembl.org/pub/release-98/species_EnsemblVertebrates.txt)                                                                        |
| `refdata-gex-GRCh38_and_mm10-2020-A`               | Ensembl 98 for both (`human_fasta_url`, `mouse_fasta_url` in the Cell Ranger build notes) | `GRCh38.p13`, `GRCm38.p6` | `GCA_000001405.28`, `GCA_000001635.8` | [Ensembl release 98 species table](https://ftp.ensembl.org/pub/release-98/species_EnsemblVertebrates.txt)                                                                        |
| `refdata-cellranger-vdj-GRCm38-alts-ensembl-7.0.0` | Ensembl 94 (`input_fasta_files` starts with `release-94/`)                                | `GRCm38.p6`               | `GCA_000001635.8`                     | The `#!genome-build` and `#!genome-build-accession` lines of the [Ensembl release 94 GTF](https://ftp.ensembl.org/pub/release-94/gtf/mus_musculus/Mus_musculus.GRCm38.94.gtf.gz) |
| `refdata-cellranger-arc-GRCm39-2024-A`             | Ensembl 110 (`fasta_url` in the ARC build notes)                                          | `GRCm39`                  | `GCA_000001635.9`                     | [Ensembl release 110 species table](https://ftp.ensembl.org/pub/release-110/species_EnsemblVertebrates.txt)                                                                      |
| `refdata-cellranger-arc-GRCh38-2020-A`             | Ensembl 98 (`fasta_url` in the ARC build notes)                                           | `GRCh38.p13`              | `GCA_000001405.28`                    | [Ensembl release 98 species table](https://ftp.ensembl.org/pub/release-98/species_EnsemblVertebrates.txt)                                                                        |
| `refdata-cellranger-arc-GRCh38-2020-A-2.0.0`       | Ensembl 98 (`fasta_url` in the ARC build notes)                                           | `GRCh38.p13`              | `GCA_000001405.28`                    | [Ensembl release 98 species table](https://ftp.ensembl.org/pub/release-98/species_EnsemblVertebrates.txt)                                                                        |
| `refdata-cellranger-arc-mm10-2020-A-2.0.0`         | Ensembl 98 GRCm38 (`fasta_url` in the ARC build notes)                                    | `GRCm38.p6`               | `GCA_000001635.8`                     | [Ensembl release 98 species table](https://ftp.ensembl.org/pub/release-98/species_EnsemblVertebrates.txt)                                                                        |

### Motifs

Each ARC package's `motifs_url` is the `motifs_url` in its build script in the ARC build notes.

| Package                                      | `motifs_url`                                                                                                   |
| -------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `refdata-cellranger-arc-GRCm39-2024-A`       | <https://jaspar.elixir.no/download/data/2024/CORE/JASPAR2024_CORE_vertebrates_non-redundant_pfms_jaspar.txt>   |
| `refdata-cellranger-arc-GRCh38-2020-A`       | <https://jaspar.genereg.net/download/data/2018/CORE/JASPAR2018_CORE_vertebrates_non-redundant_pfms_jaspar.txt> |
| `refdata-cellranger-arc-GRCh38-2020-A-2.0.0` | <https://jaspar.genereg.net/download/data/2018/CORE/JASPAR2018_CORE_vertebrates_non-redundant_pfms_jaspar.txt> |
| `refdata-cellranger-arc-mm10-2020-A-2.0.0`   | <https://jaspar.genereg.net/download/data/2018/CORE/JASPAR2018_CORE_vertebrates_non-redundant_pfms_jaspar.txt> |

The `regions/motifs.pfm` in `refdata-cellranger-arc-GRCm39-2024-A` has the same 879 motif IDs and the same matrices as the file at its `motifs_url`. Only the headers differ, because the build script rewrites `>MA0004.1	Arnt` as `>Arnt_MA0004.1`.

## Custom reference packages

These sources were checked on 2026-12-08. Every custom package has a `reference_json_path`, and its name is the directory that contains `reference.json`. Each genome name is the `genomes` value in that `reference.json`, which is the package name.

### Mouse strains

These packages were built with Cell Ranger 10.0.0 (`mkref_version` `cellranger-10.0.0` in `reference.json`). The assembly and gene set are the `#!genome-build-accession` and `#!genebuild-last-updated` header lines of each package's `genes/genes.gtf.gz`, which the lab read on the production server. `annotation_release` is the gene set's directory name on the FTP. `source_urls` are the `softmasked.fa.bgz` and `genes.gtf.gz` of that gene set, the files listed on the [Mouse Genomes Project page](https://projects.ensembl.org/mouse_genomes/).

| Package         | `assembly_name`   | `assembly_accession` | `#!genebuild-last-updated` | `annotation_release` |
| --------------- | ----------------- | -------------------- | -------------------------- | -------------------- |
| `mm-c57bl6j-v3` | `C57BL_6J_T2T_v1` | `GCA_964188535.1`    | `2024-08`                  | `2024_08`            |
| `mm-dba2j-v3`   | `DBA_2J_v3`       | `GCA_921998315.2`    | `2025-07`                  | `2025_07`            |

The GTFs of both gene sets label long non-coding genes `lncRNA`. They have no `lincRNA` or `antisense` genes, which are the long non-coding biotypes in the build's gene filter, so the `build_notes` say that the packages have no long non-coding genes.

`mm-c57bl6nj-v3` is not in `seed-data.json`. Its `genes/genes.gtf.gz` has the `C57BL_6J_T2T_v1` header lines, and its `reference.json` has the same `fasta_hash` and `gtf_hash.gz` as `mm-c57bl6j-v3`'s. It was built from C57BL/6J T2T files, not C57BL/6NJ files.

### `calJac240_pri_t2t_marmoset`

The assembly name, accession, annotation source and annotation release were given by the lab. The [NCBI Datasets API report for `GCF_049354715.1`](https://api.ncbi.nlm.nih.gov/datasets/v2/genome/accession/GCF_049354715.1/dataset_report) agrees with all four: `assembly_name` `calJac240_pri`, and annotation `GCF_049354715.1-RS_2025_12` from `NCBI RefSeq`. `source_urls` are the assembly's NCBI FTP directory and its annotation report. It has no `build_notes`, because the build steps are not recorded.

## Probe sets

`probe_set_urls` are 10x Genomics' predesigned probe sets. The API downloads each URL itself and reads every field from the `#` header lines of the CSV. The probe set's name is its `#panel_name`.

The four `2020-A` probe sets (Human and Mouse, `v1.0` and `v1.0.1`) were added on 2026-12-08. Each URL returned HTTP 200, and each CSV has every header line the API requires.

Custom probe sets are not in `seed-data.json`. The Chromium dataset sync uploads one when a dataset's `cellranger multi` config refers to it and the API doesn't have it yet.
