import * as z from "zod";
import { fetchOrThrow, send, type Api, type Schemas } from "../api.ts";
import { matches } from "../compare.ts";
import type { RawRow } from "../export-workbook.ts";
import { buildEach, emails, lookup, parseRows, text } from "../rows.ts";
import { syncIds } from "../sync.ts";

const STARTED_AT = "2014-01-01T00:00:00.000Z";

const ProjectRow = z.object({
  name: text,
  members: emails,
});

type ProjectRow = z.infer<typeof ProjectRow>;

export function buildProject(
  row: ProjectRow,
  personIds: Map<string, string>,
): Schemas["NewProject"] {
  return {
    name: row.name,
    members: row.members.map((e) => lookup(personIds, e, "person")),
    active_period: { started_at: STARTED_AT, ended_at: null },
  };
}

// Returns a map from name to ID
export async function syncProjects(
  api: Api,
  rawRows: RawRow[],
  personIds: Map<string, string>,
): Promise<Map<string, string>> {
  const rows = await parseRows(api, "project", ProjectRow, rawRows, (row) =>
    String(row.name),
  );
  const projects = await buildEach(
    api,
    "project",
    rows,
    (row) => row.name,
    (row) => buildProject(row, personIds),
  );

  const existing = await fetchOrThrow(api.client.GET("/projects/detailed"));
  const existingByName = new Map(existing.map((p) => [p.name, p]));

  const ids = new Map<string, string>();

  for (const project of projects) {
    const current = existingByName.get(project.name);

    if (!current) {
      const created = await send(
        api,
        { entity: "project", id: project.name },
        project,
        api.client.POST("/projects", { body: project }),
      );
      if (created) {
        ids.set(created.name, created.id);
      }
      continue;
    }

    ids.set(current.name, current.id);

    await addProjectMembers(api, current, project.members);
  }

  return ids;
}

// Members are never removed, because people also add them in the web app
export async function addProjectMembers(
  api: Api,
  { id, name, members }: Schemas["ProjectDetailed"],
  personIds: string[],
): Promise<void> {
  const missing = [...new Set(personIds)].filter((p) => !members.includes(p));

  if (missing.length > 0) {
    await send(
      api,
      { entity: "project", id: name },
      missing,
      api.client.POST("/projects/{id}/people", {
        params: { path: { id } },
        body: missing,
      }),
    );
  }
}
