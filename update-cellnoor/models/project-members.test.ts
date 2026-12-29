import { expect, test } from "bun:test";
import {
  parseGroups,
  parseLdapEmails,
  unixGroupsByProject,
} from "./project-members.ts";

test("only a researcher's project name ends in Lab", () => {
  const groups = unixGroupsByProject([
    {
      name: "Adam Williams",
      entity_type: "Researcher",
      unix_group: "williams-lab",
    },
    {
      name: "Computational Sciences",
      entity_type: "Service",
      unix_group: "compsci",
    },
    { name: "MorPhiC", entity_type: "Project", unix_group: "morphic" },
    { name: "No Group", entity_type: "Project", unix_group: null },
  ]);

  expect([...groups]).toEqual([
    ["adam williams lab", "williams-lab"],
    ["computational sciences", "compsci"],
    ["morphic", "morphic"],
  ]);
});

test("getent output is parsed into usernames by group", () => {
  const output = [
    "morphic:*:13841:flemip,kendra,alcofj",
    "williams-lab:*:13570:svc-smrtanalysis",
    "empty-lab:*:13571:",
    "",
  ].join("\n");

  expect([...parseGroups(output)]).toEqual([
    ["morphic", ["flemip", "kendra", "alcofj"]],
    ["williams-lab", ["svc-smrtanalysis"]],
    ["empty-lab", []],
  ]);
});

test("ldapsearch output is parsed into emails by username", () => {
  const output = `dn: CN=Juliana Alcoforado Diniz alcofj,OU=Users,OU=Lab-Paul Robson,OU=Departme
 nts,OU=Connecticut,DC=jax,DC=org
sAMAccountName: alcofj
mail: Juliana.AlcoforadoDiniz@jax.org

dn: CN=svc-smrtanalysis,DC=jax,DC=org
sAMAccountName: svc-smrtanalysis

dn: CN=Someone,DC=jax,DC=org
mail: Someone.With.A.Long.Name
 @jax.org
sAMAccountName: Someone

# refldap://jax.org/CN=Configuration,DC=jax,DC=org
`;

  expect([...parseLdapEmails(output)]).toEqual([
    ["alcofj", "juliana.alcoforadodiniz@jax.org"],
    ["someone", "someone.with.a.long.name@jax.org"],
  ]);
});
