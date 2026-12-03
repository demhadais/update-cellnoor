import {
  fetchOrThrow,
  reportApiError,
  reportLocalError,
  send,
  type Api,
  type FetchResult,
  type Schemas,
} from "./api.ts";
import type { Subject } from "./report.ts";

export type SeedData = {
  single_index_set_urls: string[];
  dual_index_set_urls: string[];
  tenx_assays: Schemas["NewTenxAssay"][];
  multiplexing_tags: Schemas["MultiplexingTag"][];
  reference_packages: Omit<Schemas["NewReferencePackage"], "reference_json">[];
  probe_set_urls: string[];
};

const REFERENCE_PACKAGES_DIR = "/sc/service/pipelines/references";

type TenxDualIndexSet = {
  "index(i7)": string;
  "index2_workflow_a(i5)": string;
  "index2_workflow_b(i5)": string;
};

export async function uploadSeedData(
  api: Api,
  seedData: SeedData,
): Promise<Set<string>> {
  const singleIndexSetNames = new Set<string>();

  for (const url of seedData.single_index_set_urls) {
    const response = await fetch(url);
    const indexSets = (await response.json()) as Schemas["NewSingleIndexSet"][];
    indexSets.forEach(([name]) => singleIndexSetNames.add(name));

    await sendIgnoringConflict(
      api,
      { entity: "index_set", id: url },
      indexSets,
      api.client.POST("/index-sets/single", { body: indexSets }),
    );
  }

  for (const url of seedData.dual_index_set_urls) {
    const response = await fetch(url);
    const indexSets = toDualIndexSets(
      (await response.json()) as Record<string, TenxDualIndexSet>,
    );

    await sendIgnoringConflict(
      api,
      { entity: "index_set", id: url },
      indexSets,
      api.client.POST("/index-sets/dual", { body: indexSets }),
    );
  }

  for (const assay of seedData.tenx_assays) {
    await sendIgnoringConflict(
      api,
      {
        entity: "tenx_assay",
        id: `${assay.name} ${assay.chemistry_version} ${assay.sample_multiplexing} ${assay.chromium_chip}`,
      },
      assay,
      api.client.POST("/10x-assays", { body: assay }),
    );
  }

  for (const tag of seedData.multiplexing_tags) {
    await sendIgnoringConflict(
      api,
      { entity: "multiplexing_tag", id: `${tag.type} ${tag.tag_id}` },
      tag,
      api.client.POST("/multiplexing-tags", { body: tag }),
    );
  }

  await uploadReferencePackages(api, seedData.reference_packages);
  await uploadProbeSets(api, seedData.probe_set_urls);

  return singleIndexSetNames;
}

async function uploadReferencePackages(
  api: Api,
  packages: SeedData["reference_packages"],
): Promise<void> {
  const existing = new Set(
    (await fetchOrThrow(api.client.GET("/reference-packages"))).map(
      (p) => p.name,
    ),
  );

  for (const referencePackage of packages) {
    if (existing.has(referencePackage.name)) {
      continue;
    }

    const subject = {
      entity: "reference_package",
      id: referencePackage.name,
    } as const;

    try {
      const body = {
        ...referencePackage,
        reference_json: await readReferenceJson(referencePackage.name),
      };
      await send(
        api,
        subject,
        body,
        api.client.POST("/reference-packages", { body }),
      );
    } catch (error) {
      await reportLocalError(api, subject, referencePackage, error);
    }
  }
}

// The same package can be installed under more than one 10x* directory
async function readReferenceJson(name: string): Promise<unknown> {
  const pattern = `10x*/${name}/reference.json`;
  const paths = await Array.fromAsync(
    new Bun.Glob(pattern).scan({
      cwd: REFERENCE_PACKAGES_DIR,
      absolute: true,
      followSymlinks: true,
    }),
  );
  const [json, ...others] = new Set(
    await Promise.all(paths.map((path) => Bun.file(path).text())),
  );

  if (json === undefined) {
    throw new Error(`found no ${REFERENCE_PACKAGES_DIR}/${pattern}`);
  }
  if (others.length > 0) {
    throw new Error(`found different ${paths.join(" and ")}`);
  }

  return JSON.parse(json);
}

async function uploadProbeSets(api: Api, urls: string[]): Promise<void> {
  const existing = new Set(
    (await fetchOrThrow(api.client.GET("/probe-sets"))).map(
      (p) => p.download_url,
    ),
  );

  for (const url of urls) {
    // The API stores the URL as normalized by Rust's `url` crate, which
    // follows the same WHATWG standard as `URL`
    if (existing.has(new URL(url).href)) {
      continue;
    }

    const csv = await (await fetch(url)).text();

    await send(
      api,
      { entity: "probe_set", id: url },
      { download_url: url },
      api.client.POST("/probe-sets", {
        params: { query: { download_url: url } },
        body: csv,
        bodySerializer: (body) => body,
        headers: { "Content-Type": "text/plain; charset=utf-8" },
      }),
    );
  }
}

export function toDualIndexSets(
  tenxIndexSets: Record<string, TenxDualIndexSet>,
): Record<string, Schemas["NewDualIndexSet"]> {
  return Object.fromEntries(
    Object.entries(tenxIndexSets).map(([name, indexSet]) => [
      name,
      {
        index_i7: indexSet["index(i7)"],
        index2_workflow_a_i5: indexSet["index2_workflow_a(i5)"],
        index2_workflow_b_i5: indexSet["index2_workflow_b(i5)"],
      },
    ]),
  );
}

async function sendIgnoringConflict(
  api: Api,
  subject: Subject,
  request: unknown,
  call: Promise<FetchResult<unknown>>,
): Promise<void> {
  const { error, response } = await call;

  if (response.ok || response.status === 409) {
    return;
  }

  await reportApiError(api, subject, request, response.status, error);
}
