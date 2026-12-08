import { describe, expect, test } from "bun:test";
import {
  libraryReadableIds,
  changedFiles,
  parsePipeline,
  parseProbeSetPaths,
  parseReferencePackageNames,
  selectFiles,
  type DatasetFile,
} from "./chromium-datasets.ts";

describe("parsePipeline", () => {
  test("takes the name and command from the cmdline, and the version from either form of `pipelines`", () => {
    expect(
      parsePipeline("cellranger multi --id=x --csv=config.csv\n", {
        pipelines: "10.1.0",
      }),
    ).toEqual({
      pipeline_name: "cellranger",
      pipeline_command: "multi",
      pipeline_version: "10.1.0",
    });
    expect(
      parsePipeline("cellranger-arc count --id=x", {
        pipelines: "cellranger-arc-2.0.2",
      }),
    ).toEqual({
      pipeline_name: "cellranger-arc",
      pipeline_command: "count",
      pipeline_version: "2.0.2",
    });
  });

  test("rejects a cmdline without a command", () => {
    expect(() =>
      parsePipeline("cellranger\n", { pipelines: "10.1.0" }),
    ).toThrow();
  });
});

describe("parseReferencePackageNames", () => {
  test("reads the gene expression reference from a cellranger multi invocation's config", () => {
    const invocation = `# [gene-expression]
# reference,/sc/service/pipelines/references/10x-rna/refdata-gex-GRCm39-2024-A
# expect-cells,20000
# include-introns,false
# create-bam,true
# [libraries]
# fastq_id,fastqs,feature_types
# 26CH135-L1_GT26-26430_TCTTACTTGC-CTAGAGGTCA,/gt/gt_delivery/jax/SingleCellBiology_Group_CT/20261126_GT26-FlynnB-346,Gene Expression
# [samples]
# sample_id,ocm_barcode_ids,description
# IFA17-10,OB1,Mesenteric Lymph Node
# IFA17-17,OB2,Mesenteric Lymph Node
# IFA18-16,OB3,Mesenteric Lymph Node
# IFA18-6,OB4,Mesenteric Lymph Node
@include "rna/sc_multi_cs.mro"

call SC_MULTI_CS(
    no_preflight = false,
    config       = {
        bytes: null,
        file:  "/sc/service/tmp/work/db/52c83242609d03808c3b354cb076f1/26CH135-L1_IFA17-IFA18.csv",
    },
    sample_desc  = "",
    sample_id    = "26CH135-L1_IFA17-IFA18",
)
`;
    expect(
      parseReferencePackageNames(
        invocation,
        "cellranger multi --id=26CH135-L1_IFA17-IFA18 --csv=26CH135-L1_IFA17-IFA18.csv",
      ),
    ).toEqual(["refdata-gex-GRCm39-2024-A"]);
  });

  test("reads the vdj reference and skips the feature reference in a cellranger multi config", () => {
    const invocation = `# [gene-expression]
# reference,/references/10x-rna/refdata-gex-GRCh38-2024-A/
# [feature]
# reference,26CH1-L1_feature_ref.csv
# [vdj]
# reference,/references/10x-vdj/refdata-cellranger-vdj-GRCh38-alts-ensembl-7.1.0
@include "rna/sc_multi_cs.mro"
`;
    expect(parseReferencePackageNames(invocation, "")).toEqual([
      "refdata-gex-GRCh38-2024-A",
      "refdata-cellranger-vdj-GRCh38-alts-ensembl-7.1.0",
    ]);
  });

  test("reads reference_path and vdj_reference_path from other invocations", () => {
    expect(
      parseReferencePackageNames(
        `call SC_ATAC_GEX_COUNTER_CS(
    sample_id                   = "42_4",
    reference_path              = "/references/10x-arc/refdata-cellranger-arc-GRCh38-2020-A-2.0.0",
    feature_reference           = null,
)`,
        "",
      ),
    ).toEqual(["refdata-cellranger-arc-GRCh38-2020-A-2.0.0"]);
    expect(
      parseReferencePackageNames(
        `    vdj_reference_path = "/references/10x-vdj/refdata-cellranger-vdj-GRCm38-alts-ensembl-7.0.0",`,
        "",
      ),
    ).toEqual(["refdata-cellranger-vdj-GRCm38-alts-ensembl-7.0.0"]);
  });

  test("falls back to the cmdline when the invocation has no reference", () => {
    expect(
      parseReferencePackageNames(
        "",
        "cellranger count --id=x --transcriptome=/references/10x-rna/refdata-gex-GRCh38-2024-A --expect-cells=6000",
      ),
    ).toEqual(["refdata-gex-GRCh38-2024-A"]);
    expect(
      parseReferencePackageNames(
        "call SC_ATAC_COUNTER_CS()",
        'cellranger-atac count --id=x --reference "/references/10x-atac/refdata-cellranger-arc-GRCh38-2024-A"\n',
      ),
    ).toEqual(["refdata-cellranger-arc-GRCh38-2024-A"]);
  });

  test("finds no reference when neither file has one", () => {
    expect(
      parseReferencePackageNames(
        "call SC_MULTI_CS()",
        "cellranger multi --id=x --csv=x.csv",
      ),
    ).toEqual([]);
  });
});

describe("a cellranger multi invocation with probe sets", () => {
  const invocation = `# [gene-expression]
# create-bam,false
# probe-set,/sc/service/analysis/develop/nf-tenx/assets/probe_sets/custom/Custom-ProbeSet_TNNT2-EGFP-WPRE_GRCm39-2024-A.csv
# probe-set,/sc/service/analysis/develop/nf-tenx/assets/probe_sets/chromium/Chromium_Mouse_Transcriptome_Probe_Set_v2.0.0_GRCm39-2024-A.csv
# #reference,/sc/service/pipelines/references/10x-rna/refdata-gex-GRCm39-2024-A
#
#
# [libraries]
# fastq_id,fastqs,feature_types
# 26CH034-L2_GT26-20012_GACCTCTATC-TTACACCTCG,/gt/gt_delivery/jax/SingleCellBiology_Group_CT/20260601_GT26-FlynnB-217,Gene Expression
#
# [samples]
# sample_id,probe_barcode_ids,description
# WT_M285,A-A04,Heart
#
@include "rna/sc_multi_cs.mro"

call SC_MULTI_CS(
    no_preflight = false,
    config       = {
        bytes: null,
        file:  "/sc/service/tmp/pubdir/flex_multi/26CH034-L2-L3-L4-L5_Hinson-Pool1.csv",
    },
    sample_desc  = "",
    sample_id    = "26CH034-Hinson-Pool1",
)
`;

  test("reads every probe set in a cellranger multi config", () => {
    expect(parseProbeSetPaths(invocation)).toEqual([
      "/sc/service/analysis/develop/nf-tenx/assets/probe_sets/custom/Custom-ProbeSet_TNNT2-EGFP-WPRE_GRCm39-2024-A.csv",
      "/sc/service/analysis/develop/nf-tenx/assets/probe_sets/chromium/Chromium_Mouse_Transcriptome_Probe_Set_v2.0.0_GRCm39-2024-A.csv",
    ]);
  });

  test("skips a commented-out reference", () => {
    expect(
      parseReferencePackageNames(
        invocation,
        "cellranger multi --id=26CH034-Hinson-Pool1 --csv=26CH034-L2-L3-L4-L5_Hinson-Pool1.csv",
      ),
    ).toEqual([]);
  });
});

describe("libraryReadableIds", () => {
  test("extracts every library ID before the specimen names", () => {
    expect(
      libraryReadableIds(
        "/sc/service/delivery/lab/10x-genomics/25E5-L1-25E5-L12_25E5-L3-specimen",
      ),
    ).toEqual(["25E5-L1", "25E5-L12"]);
    expect(libraryReadableIds("/delivery/26CH12-L10_specimen")).toEqual([
      "26CH12-L10",
    ]);
  });
});

describe("selectFiles", () => {
  test("keeps uploadable CSVs and HTMLs, and the cellranger-atac summary", () => {
    expect(
      selectFiles("/dataset", [
        "cellranger-multi/per_sample_outs/A/metrics_summary.csv",
        "cellranger-multi/per_sample_outs/A/web_summary.html",
        "cellranger-multi/per_sample_outs/A/count/feature_reference.csv",
        "cellranger-multi/config.json",
        "cellranger-multi/summary.json",
        "cellranger-atac/summary.json",
      ]),
    ).toEqual([
      {
        path: "/dataset/cellranger-multi/per_sample_outs/A/metrics_summary.csv",
        name: "per_sample_outs/A/metrics_summary.csv",
      },
      {
        path: "/dataset/cellranger-multi/per_sample_outs/A/web_summary.html",
        name: "per_sample_outs/A/web_summary.html",
      },
      { path: "/dataset/cellranger-atac/summary.json", name: "summary.json" },
    ]);
  });
});

describe("changedFiles", () => {
  const summary: DatasetFile = {
    path: "/dataset/cellranger-multi/summary.csv",
    name: "summary.csv",
  };
  const webSummary: DatasetFile = {
    path: "/dataset/cellranger-multi/per_sample_outs/A/web_summary.html",
    name: "per_sample_outs/A/web_summary.html",
  };

  test("returns nothing when every hash matches", () => {
    expect(
      changedFiles(
        new Map([
          ["summary.csv", "aa"],
          ["per_sample_outs/A/web_summary.html", "bb"],
        ]),
        [
          { file: summary, hash: "aa" },
          { file: webSummary, hash: "bb" },
        ],
      ),
    ).toEqual([]);
  });

  test("returns files whose hash differs or that are missing remotely", () => {
    expect(
      changedFiles(new Map([["summary.csv", "aa"]]), [
        { file: summary, hash: "cc" },
        { file: webSummary, hash: "bb" },
      ]),
    ).toEqual([summary, webSummary]);

    expect(
      changedFiles(new Map([["summary.csv", "aa"]]), [
        { file: summary, hash: "aa" },
        { file: webSummary, hash: "bb" },
      ]),
    ).toEqual([webSummary]);
  });

  test("ignores remote files that no longer exist locally", () => {
    expect(
      changedFiles(
        new Map([
          ["summary.csv", "aa"],
          ["per_sample_outs/B/web_summary.html", "bb"],
        ]),
        [{ file: summary, hash: "aa" }],
      ),
    ).toEqual([]);
  });
});
