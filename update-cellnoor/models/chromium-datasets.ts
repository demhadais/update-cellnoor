import { basename, dirname } from "path";
import * as z from "zod";
import {
  fetchOrThrow,
  reportApiError,
  reportLocalError,
  send,
  type Api,
  type Schemas,
} from "../api.ts";
import { matches } from "../compare.ts";
import { EASTERN_STANDARD_TIME, lookup } from "../rows.ts";

const LIBRARY_READABLE_ID = /25E\d+-L\d+|26CH\d+-L\d+/g;

// The API rejects files with any other name (see cellnoor-api's
// handlers/chromium_datasets/upload_files/upload_path.rs)
const UPLOADABLE_FILENAMES = new Set([
  "metrics_summary.csv",
  "qc_library_metrics.csv",
  "qc_report.html",
  "qc_sample_metrics.csv",
  "summary.csv",
  "web_summary.html",
]);
const ATAC_SUMMARY = "cellranger-atac/summary.json";

type NewChromiumDataset = Schemas["NewChromiumDataset"];
type ChromiumDataset = Schemas["ChromiumDatasetDetailed"];
type FileTreeNode = Schemas["ChromiumDatasetParsedFileDataFileTree"];

// `name` is the path relative to the pipeline directory, which is how the API
// expects files to be named
export type DatasetFile = { path: string; name: string };
export type HashedFile = { file: DatasetFile; hash: string };

export function libraryReadableIds(datasetDir: string): string[] {
  const [libraries = ""] = basename(datasetDir).split("_");
  return [...libraries.matchAll(LIBRARY_READABLE_ID)].map(([id]) => id);
}

// `relativePaths` are relative to `datasetDir`, so they start with the
// pipeline directory
export function selectFiles(
  datasetDir: string,
  relativePaths: string[],
): DatasetFile[] {
  return relativePaths
    .filter(
      (p) =>
        p === ATAC_SUMMARY ||
        (/\.(csv|html)$/.test(p) && UPLOADABLE_FILENAMES.has(basename(p))),
    )
    .map((p) => ({
      path: `${datasetDir}/${p}`,
      name: p.slice(p.indexOf("/") + 1),
    }));
}

async function listFiles(datasetDir: string): Promise<DatasetFile[]> {
  const glob = new Bun.Glob("*/**/*.{csv,html,json}");
  const relativePaths = await Array.fromAsync(glob.scan({ cwd: datasetDir }));
  return selectFiles(datasetDir, relativePaths.toSorted());
}

const PipelineMetadata = z.object({ metadata_generated_date: z.string() });

const Versions = z.object({ pipelines: z.string() });

async function readPipelineMetadata(datasetDir: string) {
  return (
    Bun.file(`${datasetDir}/pipeline-metadata.json`)
      .text()
      // This step is necessary because cellranger-arc outputs JSON with `NaN`, causing a parsing failure. We just need to
      // make the JSON work, and we don't care if we accidentally replace NaN inside a string (which would be valid JSON)
      .then((rawJson) => rawJson.replaceAll("NaN", "null"))
      .then(JSON.parse)
      .then((md) => PipelineMetadata.parse(md))
  );
}

// `versions.pipelines` is either "10.1.0" or "cellranger-arc-2.0.1"
export function parsePipeline(cmdline: string, versions: unknown) {
  const [pipeline_name, pipeline_command] = z
    .tuple([z.string(), z.string()], z.string())
    .parse(cmdline.trim().split(/\s+/));
  const { pipelines } = Versions.parse(versions);

  return {
    pipeline_name,
    pipeline_command,
    pipeline_version: pipelines.slice(pipelines.lastIndexOf("-") + 1),
  };
}

// `cellranger multi` writes its config CSV as comments at the top of
// `_invocation` (see the example in chromium-datasets.test.ts). The
// `reference` in its `[feature]` section is a feature-barcode CSV, not a
// reference package: TheJacksonLaboratory/nf-tenx's
// modules/cellranger_multi.nf adds one for feature barcoding
function multiConfigReferencePaths(invocation: string): string[] {
  const paths: string[] = [];
  let section = "";

  for (const line of invocation.split("\n")) {
    const comment = line.match(/^#\s*(.*?)\s*$/)?.[1];
    if (comment === undefined) {
      continue;
    }

    section = comment.match(/^\[(.+)\]$/)?.[1] ?? section;
    const path = comment.match(/^reference,(.+)$/)?.[1];
    if (path && (section === "gene-expression" || section === "vdj")) {
      paths.push(path);
    }
  }

  return paths;
}

// The other pipelines' `_invocation` has `reference_path` (`vdj_reference_path`
// for `cellranger vdj`), the inputs of 10XGenomics/cellranger's
// mro/rna/sc_rna_counter_cs.mro and mro/rna/sc_vdj_assembler_cs.mro. In
// `_cmdline`, TheJacksonLaboratory/nf-tenx's modules/cellranger_*.nf pass
// `--transcriptome` to `cellranger count` and `--reference` to the others
export function parseReferencePackageNames(
  invocation: string,
  cmdline: string,
): string[] {
  let paths = [
    ...multiConfigReferencePaths(invocation),
    ...[...invocation.matchAll(/\w*reference_path\s*=\s*"([^"]+)"/g)].flatMap(
      ([, path]) => path ?? [],
    ),
  ];

  if (paths.length === 0) {
    paths = [
      ...cmdline.matchAll(/--(?:reference|transcriptome)(?:=|\s+)"?([^"\s]+)/g),
    ].flatMap(([, path]) => path ?? []);
  }

  if (paths.length === 0) {
    throw new Error("found no reference path in _invocation or _cmdline");
  }

  return paths.map((path) => basename(path));
}

async function readPipeline(datasetDir: string) {
  const [cmdlinePath, ...others] = await Array.fromAsync(
    new Bun.Glob("*/_files/_cmdline").scan({ cwd: datasetDir, absolute: true }),
  );
  if (cmdlinePath === undefined || others.length > 0) {
    throw new Error(`expected exactly one */_files/_cmdline in ${datasetDir}`);
  }

  const filesDir = dirname(cmdlinePath);
  const cmdline = await Bun.file(cmdlinePath).text();
  const invocation = Bun.file(`${filesDir}/_invocation`);

  return {
    pipeline: parsePipeline(
      cmdline,
      await Bun.file(`${filesDir}/_versions`).json(),
    ),
    referencePackageNames: parseReferencePackageNames(
      (await invocation.exists()) ? await invocation.text() : "",
      cmdline,
    ),
  };
}

async function buildDataset(
  datasetDir: string,
  ids: {
    libraries: Map<string, string>;
    referencePackages: Map<string, string>;
  },
): Promise<NewChromiumDataset> {
  const metadata = await readPipelineMetadata(datasetDir);
  const { pipeline, referencePackageNames } = await readPipeline(datasetDir);

  return {
    name: basename(datasetDir),
    // Just hardcode UTC-5 (Eastern Standard Time)
    delivered_at: new Date(
      `${metadata.metadata_generated_date}${EASTERN_STANDARD_TIME}`,
    ).toISOString(),
    ...pipeline,
    library_ids: libraryReadableIds(datasetDir).map((id) =>
      lookup(ids.libraries, id, "library"),
    ),
    reference_package_ids: referencePackageNames.map((name) =>
      lookup(ids.referencePackages, name, "reference_package"),
    ),
  };
}

function datasetKey(deliveredAt: string, libraryReadableIds: string[]): string {
  return JSON.stringify([
    Date.parse(deliveredAt),
    libraryReadableIds.toSorted(),
  ]);
}

export async function syncChromiumDatasets(
  api: Api,
  datasetDirs: string[],
  libraryIds: Map<string, string>,
): Promise<void> {
  const existing = await fetchOrThrow(
    api.client.GET("/chromium-datasets/detailed"),
  );
  const referencePackages = await fetchOrThrow(
    api.client.GET("/reference-packages"),
  );
  const referencePackageIds = new Map(
    referencePackages.map((p) => [p.name, p.id]),
  );
  const existingByKey = new Map(
    existing.map((d) => [
      datasetKey(
        d.delivered_at,
        d.libraries.map((l) => l.readable_id),
      ),
      d,
    ]),
  );

  for (const datasetDir of datasetDirs) {
    try {
      const dataset = await buildDataset(datasetDir, {
        libraries: libraryIds,
        referencePackages: referencePackageIds,
      });
      const files = await listFiles(datasetDir);
      const current = existingByKey.get(
        datasetKey(dataset.delivered_at, libraryReadableIds(datasetDir)),
      );

      if (current) {
        await updateDataset(api, dataset, current);
      }

      const target =
        current ??
        (await send(
          api,
          { entity: "chromium_dataset", id: dataset.name },
          dataset,
          api.client.POST("/chromium-datasets", { body: dataset }),
        ));

      if (target) {
        await syncFiles(api, target, dataset.name, files);
      }
    } catch (error) {
      await reportLocalError(
        api,
        { entity: "chromium_dataset", id: basename(datasetDir) },
        datasetDir,
        error,
      );
    }
  }
}

async function updateDataset(
  api: Api,
  dataset: NewChromiumDataset,
  current: ChromiumDataset,
): Promise<void> {
  const { library_ids: _, reference_package_ids, ...record } = dataset;

  const currentReferencePackageIds = current.reference_packages.map(
    (p) => p.id,
  );
  if (
    JSON.stringify(reference_package_ids.toSorted()) !==
    JSON.stringify(currentReferencePackageIds.toSorted())
  ) {
    await reportLocalError(
      api,
      { entity: "chromium_dataset", id: dataset.name },
      dataset,
      new Error(
        `its reference packages can't be changed from ${current.reference_packages.map((p) => p.name).join(", ")}, because cellnoor can't change the reference packages of a Chromium dataset it already has`,
      ),
    );
  }

  if (!matches(record, current)) {
    await send(
      api,
      { entity: "chromium_dataset", id: dataset.name },
      record,
      api.client.PUT("/chromium-datasets/{id}", {
        params: { path: { id: current.id } },
        body: record,
      }),
    );
  }
}

function remoteHashes(nodes: FileTreeNode[]): [string, string][] {
  return nodes.flatMap((node): [string, string][] =>
    node.type === "file"
      ? [[node.path, Buffer.from(node.sha256_hash).toString("hex")]]
      : remoteHashes(node.children),
  );
}

export function changedFiles(
  remote: Map<string, string>,
  local: HashedFile[],
): DatasetFile[] {
  return local
    .filter(({ file, hash }) => remote.get(file.name) !== hash)
    .map(({ file }) => file);
}

async function hashFile(file: DatasetFile): Promise<HashedFile> {
  const bytes = await Bun.file(file.path).bytes();
  return {
    file,
    hash: new Bun.CryptoHasher("sha256").update(bytes).digest("hex"),
  };
}

async function syncFiles(
  api: Api,
  dataset: ChromiumDataset,
  identifier: string,
  files: DatasetFile[],
): Promise<void> {
  const changed = changedFiles(
    new Map(remoteHashes(dataset.files)),
    await Promise.all(files.map(hashFile)),
  );

  if (changed.length > 0) {
    await uploadFiles(api, dataset.id, identifier, changed);
  }
}

// The `/files` route isn't in the API's OpenAPI spec, so it can't be called
// through `api.client`
async function uploadFiles(
  api: Api,
  datasetId: string,
  identifier: string,
  files: DatasetFile[],
): Promise<void> {
  const body = new FormData();
  for (const file of files) {
    body.append("file", Bun.file(file.path), file.name);
  }

  const response = await fetch(
    `${api.baseUrl}/chromium-datasets/${datasetId}/files`,
    { method: "POST", headers: api.headers, body },
  );

  if (!response.ok) {
    await reportApiError(
      api,
      { entity: "chromium_dataset_file", id: identifier },
      files.map(({ name }) => name),
      response.status,
      await response.text(),
    );
  }
}
