// The kit as a whole: its domains, ready for `kernable.app({ domains: kitDomains() })`.

import type { Domain } from "@kernable/sdk";

import { accountDomain } from "./account/index.ts";
import { installRelations } from "./authorization/middleware.ts";
import { groupDomain } from "./group/index.ts";
import { identityDomain } from "./identity/index.ts";
import { invitationDomain } from "./invitation/index.ts";
import { declareKitTools } from "./mcp.ts";
import { tenancyDomain } from "./tenancy/index.ts";

export { relation, parent } from "./authorization/relations.ts";
export { Explain, useAuthorizationStore } from "./authorization/middleware.ts";
export { visibility } from "./authorization/visibility.ts";
export { PLATFORM_TENANT } from "./shared/constants.ts";
export { KIT_TOOLS, type KitTool } from "./mcp.ts";

import { PASSKEYS } from "./shared/constants.ts";

/** The relying party passkeys are bound to: your domain (`example.com`), a name, the origins your pages are served from. */
export function usePasskeys(rp: { rpId: string; rpName: string; origins: string[] }): void {
  Object.assign(PASSKEYS, rp);
}

/**
 * Every domain of the kit, with the relations declared so far: declare yours (`relation`,
 * `parent`) before calling it.
 */
export function kitDomains(): Domain[] {
  installRelations();
  return [tenancyDomain, accountDomain, identityDomain, groupDomain, invitationDomain];
}

// The kit's MCP tools: the reads with MCP on, the writes once allowed (`mcp: { allow: ["kit.groups"] }`).
declareKitTools([tenancyDomain, accountDomain, identityDomain, groupDomain, invitationDomain]);

/** The kit's domains for `kernable.use(...)`, so clients seal the vault fields before signing. */
export function kitSchemas(): Domain[] {
  return [tenancyDomain, accountDomain, identityDomain, groupDomain, invitationDomain];
}
