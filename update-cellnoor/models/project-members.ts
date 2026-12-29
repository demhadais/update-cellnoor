import { $ } from "bun";
import * as xlsx from "xlsx";
import * as z from "zod";
import { fetchOrThrow, reportLocalError, type Api } from "../api.ts";
import type { Config } from "../config.ts";
import type { RawRow } from "../export-workbook.ts";
import {
  optionalText,
  parseRows,
  text,
  withCanonicalColumns,
} from "../rows.ts";
import { addProjectMembers } from "./projects.ts";

const PI_LIST_COLUMNS = {
  name: "Canonical Name",
  entity_type: "Entity Type",
  unix_group: "UNIX Group",
};

const PiListRow = z.object({
  name: text,
  entity_type: z.enum(["Researcher", "Service", "Project"]),
  unix_group: optionalText,
});

type PiListRow = z.infer<typeof PiListRow>;

// Returns a map from lowercase project name to lowercase UNIX group
export function unixGroupsByProject(rows: PiListRow[]): Map<string, string> {
  return new Map(
    rows.flatMap(({ name, entity_type, unix_group }) => {
      const project = entity_type === "Researcher" ? `${name} Lab` : name;
      return unix_group
        ? [[project.toLowerCase(), unix_group.toLowerCase()] as const]
        : [];
    }),
  );
}

// Returns a map from lowercase UNIX group to lowercase usernames
export function parseGroups(getentOutput: string): Map<string, string[]> {
  return new Map(
    getentOutput
      .trim()
      .toLowerCase()
      .split("\n")
      .map((line) => {
        const [group = "", , , usernames = ""] = line.split(":");
        return [group, usernames.split(",").filter(Boolean)];
      }),
  );
}

// Returns a map from lowercase username to lowercase email
export function parseLdapEmails(ldif: string): Map<string, string> {
  // LDIF wraps a long line by starting the next one with a space
  const entries = ldif.replaceAll("\n ", "").toLowerCase().split("\n\n");

  return new Map(
    entries.flatMap((entry) => {
      const username = /^samaccountname: (.+)$/m.exec(entry)?.[1];
      const email = /^mail: (.+)$/m.exec(entry)?.[1];
      return username && email ? [[username, email] as const] : [];
    }),
  );
}

export async function syncProjectMembers(
  api: Api,
  config: Config,
  personIds: Map<string, string>,
): Promise<void> {
  try {
    await addUnixGroupMembers(api, config, personIds);
  } catch (error) {
    await reportLocalError(
      api,
      { entity: "pi_list_entry", id: "project members" },
      null,
      error,
    );
  }
}

async function addUnixGroupMembers(
  api: Api,
  config: Config,
  personIds: Map<string, string>,
): Promise<void> {
  const rows = await parseRows(
    api,
    "pi_list_entry",
    PiListRow,
    await readPiList(config.pi_list_path),
    (row) => String(row.name),
  );
  const groups = unixGroupsByProject(rows);

  const projects = await fetchOrThrow(api.client.GET("/projects/detailed"));
  const matched = projects.flatMap((project) => {
    const group = groups.get(project.name.toLowerCase());
    return group ? [{ project, group }] : [];
  });
  // Without any names, `getent group` lists every group
  if (matched.length === 0) {
    return;
  }

  const usernamesByGroup = await listGroups(matched.map(({ group }) => group));
  const usernames = new Set([...usernamesByGroup.values()].flat());
  if (usernames.size === 0) {
    return;
  }
  const emails = await listEmails(config, [...usernames]);

  // `personIds` only has the people in the workbook
  const people = await fetchOrThrow(api.client.GET("/people"));
  const personIdByEmail = new Map([
    ...people.flatMap((p) =>
      p.email ? [[p.email.toLowerCase(), p.id] as const] : [],
    ),
    ...personIds,
  ]);

  for (const { project, group } of matched) {
    const members = (usernamesByGroup.get(group) ?? []).flatMap(
      (username) => personIdByEmail.get(emails.get(username) ?? "") ?? [],
    );
    await addProjectMembers(api, project, members);
  }
}

async function readPiList(path: string): Promise<RawRow[]> {
  // Given bytes instead of text, xlsx doesn't decode them as UTF-8
  const workbook = xlsx.read(await Bun.file(path).text(), {
    type: "string",
    raw: true,
  });
  const [sheet] = Object.values(workbook.Sheets);

  return xlsx.utils
    .sheet_to_json<RawRow>(sheet!)
    .map((row) => withCanonicalColumns(row, PI_LIST_COLUMNS));
}

async function listGroups(groups: string[]): Promise<Map<string, string[]>> {
  // `getent` exits with 2 if any group doesn't exist, but prints the others
  return parseGroups(await run($`getent group ${groups}`, [0, 2]));
}

async function listEmails(
  { ldap_email, ldap_password_file }: Config,
  usernames: string[],
): Promise<Map<string, string>> {
  const filter = `(|${usernames.map((u) => `(sAMAccountName=${u})`).join("")})`;

  // Active Directory returns at most 1000 entries unless they're paged
  return parseLdapEmails(
    await run(
      $`ldapsearch -x -LLL -E pr=1000/noprompt -H ldap://ldap.jax.org -b "dc=jax,dc=org" -D ${ldap_email} -y ${ldap_password_file} ${filter} sAMAccountName mail`,
      [0],
    ),
  );
}

async function run(
  command: $.ShellPromise,
  allowedExitCodes: number[],
): Promise<string> {
  const { exitCode, stdout, stderr } = await command.nothrow().quiet();

  if (!allowedExitCodes.includes(exitCode)) {
    throw new Error(`exit code ${exitCode}: ${stderr.toString().trim()}`);
  }

  return stdout.toString();
}
