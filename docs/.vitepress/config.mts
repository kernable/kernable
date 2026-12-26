import { defineConfig } from "vitepress";
import { withMermaid } from "vitepress-plugin-mermaid";
import { fileURLToPath } from "node:url";

import { llmsPlugin, writeLlmsFull } from "./llms.ts";

const ROOT = fileURLToPath(new URL("..", import.meta.url));

// One sidebar per section: a page shows only its own section's pages.
const SIDEBARS = {
  "/start/": [
    {
      text: "Start",
      items: [
        { text: "Overview", link: "/start/" },
        { text: "Getting started", link: "/start/getting-started" },
        {
          text: "Build a shop",
          link: "/start/shop/",
          items: [
            { text: "1. Run a kernel", link: "/start/shop/1-kernel" },
            { text: "2. Aggregates and commands", link: "/start/shop/2-commands" },
            { text: "3. Read models and queries", link: "/start/shop/3-queries" },
            { text: "4. A reactor", link: "/start/shop/4-reactor" },
            { text: "5. A second language", link: "/start/shop/5-languages" },
            { text: "6. Authorization", link: "/start/shop/6-authorization" },
            { text: "7. Personal data", link: "/start/shop/7-personal-data" },
            { text: "8. Operate", link: "/start/shop/8-operate" },
            { text: "9. Accounts and sign-in", link: "/start/shop/9-sign-in" },
            { text: "10. A business process", link: "/start/shop/10-process" },
            { text: "11. An AI agent", link: "/start/shop/11-agent" },
          ],
        },
        { text: "For LLMs and coding agents", link: "/start/llms" },
      ],
    },
  ],
  "/build/": [
    { text: "Build", items: [{ text: "Overview", link: "/build/" }] },
    {
      text: "How kernable works",
      items: [
        { text: "How kernable works", link: "/build/how-it-works" },
        { text: "Event sourcing in kernable", link: "/build/event-sourcing" },
        { text: "Domains", link: "/build/domains" },
        { text: "Order and consistency", link: "/build/consistency" },
        { text: "Queries and middleware", link: "/build/queries-and-middleware" },
        { text: "Business processes", link: "/build/processes" },
        { text: "Data over time", link: "/build/data" },
      ],
    },
    {
      text: "Write your application",
      items: [
        { text: "Test your domain", link: "/build/test-domain" },
        { text: "Schedule a command", link: "/build/schedule" },
        { text: "Passwords and other secrets", link: "/build/secrets" },
        { text: "Store files and cache values", link: "/build/data-and-cache" },
        { text: "AI agents over MCP", link: "/build/mcp" },
      ],
    },
    {
      text: "Change it later",
      items: [
        { text: "Change an event's format", link: "/build/event-versions" },
        { text: "Rebuild a read model", link: "/build/rebuild-read-model" },
        { text: "Remove a listener or aggregate", link: "/build/remove-listener" },
      ],
    },
    {
      text: "Kits: tenants, accounts, roles",
      collapsed: true,
      items: [
        { text: "Overview", link: "/build/kits/" },
        { text: "Getting started", link: "/build/kits/getting-started" },
        { text: "Tenancy", link: "/build/kits/tenancy" },
        { text: "Accounts and sessions", link: "/build/kits/account" },
        { text: "Identities", link: "/build/kits/identity" },
        { text: "Groups", link: "/build/kits/group" },
        { text: "Invitations", link: "/build/kits/invitation" },
        { text: "Authorization", link: "/build/kits/authorization" },
        { text: "Your API: KitApi", link: "/build/kits/api" },
        { text: "Recipes", link: "/build/kits/recipes" },
      ],
    },
    {
      text: "Background",
      collapsed: true,
      items: [{ text: "Compared with other systems", link: "/build/comparison" }],
    },
  ],
  "/run/": [
    { text: "Run", items: [{ text: "Overview", link: "/run/" }] },
    {
      text: "Deploy",
      items: [
        { text: "Run kernable on your own servers", link: "/run/self-host" },
        { text: "Deploy, upgrade and roll back", link: "/run/deploy" },
        { text: "Monitor kernable", link: "/run/monitor" },
        { text: "Run kernable on Windows", link: "/run/windows" },
      ],
    },
    {
      text: "Keep data safe",
      items: [
        { text: "Back up, restore and move", link: "/run/backup" },
        { text: "Previews and copies", link: "/run/previews" },
        { text: "Failures and recovery", link: "/run/failures" },
      ],
    },
    {
      text: "Security",
      items: [
        { text: "Trust and keys", link: "/run/keys" },
        { text: "Mutual TLS with your own PKI", link: "/run/tls" },
        { text: "Handle an erasure request", link: "/run/erasure" },
        { text: "Compliance", link: "/run/compliance" },
      ],
    },
    {
      text: "Availability and scale",
      items: [
        { text: "Run a standby", link: "/run/standby" },
        { text: "Run read-only copies", link: "/run/readers" },
      ],
    },
    {
      text: "Advanced",
      collapsed: true,
      items: [
        { text: "Relays", link: "/run/relays" },
        { text: "Share tenants across kernels", link: "/run/partitions" },
      ],
    },
  ],
  "/cloud/": [
    {
      text: "kernable Cloud",
      items: [
        { text: "Overview", link: "/cloud/" },
        { text: "Getting started", link: "/cloud/getting-started" },
        { text: "Link your kernels", link: "/cloud/link-kernels" },
        { text: "Hosted kernels", link: "/cloud/hosted-kernels" },
        { text: "Security, organizations and tokens", link: "/cloud/security" },
        { text: "Operate", link: "/cloud/operate" },
      ],
    },
    {
      text: "Reference",
      items: [
        { text: "Cloud API", link: "/reference/cloud-api" },
        { text: "Cloud CLI", link: "/reference/cloud-cli" },
      ],
    },
  ],
  "/reference/": [
    { text: "Reference", items: [{ text: "Overview", link: "/reference/" }] },
    {
      text: "Kernel",
      items: [
        { text: "kernable start", link: "/reference/configuration" },
        { text: "CLI", link: "/reference/cli" },
        { text: "Errors", link: "/reference/errors" },
        { text: "Metrics and health", link: "/reference/metrics" },
        { text: "kernable node and project.toml", link: "/reference/node" },
        { text: "Managed nodes", link: "/reference/managed-node" },
        { text: "Benchmarks", link: "/reference/benchmarks" },
      ],
    },
    {
      text: "SDKs",
      items: [
        { text: "TypeScript SDK", link: "/reference/sdk-typescript" },
        { text: "Python SDK", link: "/reference/sdk-python" },
        { text: "Rust SDK", link: "/reference/sdk-rust" },
        { text: "Go SDK", link: "/reference/sdk-go" },
      ],
    },
    {
      text: "Protocol",
      items: [
        { text: "Protocol", link: "/reference/protocol" },
        { text: "Signatures", link: "/reference/signing" },
        { text: "Write an SDK", link: "/reference/new-sdk" },
      ],
    },
    {
      text: "kernable Cloud",
      items: [
        { text: "Cloud API", link: "/reference/cloud-api" },
        { text: "Cloud CLI", link: "/reference/cloud-cli" },
      ],
    },
  ],
};

// Every page once, in reading order, for llms-full.txt (the Cloud sidebar repeats the Cloud
// reference pages, so the Reference section's copies are dropped there).
const SIDEBAR = [
  ...SIDEBARS["/start/"],
  ...SIDEBARS["/build/"],
  ...SIDEBARS["/run/"],
  ...SIDEBARS["/cloud/"],
  ...SIDEBARS["/reference/"].filter((g) => g.text !== "kernable Cloud"),
];

export default withMermaid(
  defineConfig({
    title: "kernable",
    // Same form as the website's title: "kernable – …".
    titleTemplate: ":title – kernable",
    // Listed in kernable.com/robots.txt, next to the website's own sitemap.
    sitemap: { hostname: "https://kernable.com/docs/" },
    description: "Event sourcing and CQRS with a Rust kernel and business logic in any language",
    // Served at kernable.com/docs/, next to the website. `head` links do not get the base added.
    base: "/docs/",
    cleanUrls: true,
    head: [
      ["link", { rel: "icon", type: "image/png", href: "/docs/favicon.png" }],
      ["link", { rel: "apple-touch-icon", href: "/docs/apple-touch-icon.png" }],
    ],
    lastUpdated: false,
    // public/ holds files served as they are (kernable.AGENTS.md), not pages.
    srcExclude: ["examples/**", "scripts/**", "public/**", "build/kits/generated/**"],
    // The mermaid plugin pulls in CommonJS modules that the dev server must pre-bundle, or the
    // page stays blank in `make docs` (the production build is not affected).
    vite: { optimizeDeps: { include: ["mermaid", "fastdom"] }, plugins: [llmsPlugin(ROOT, SIDEBAR)] },
    // The whole documentation in one file for LLMs, next to the pages.
    buildEnd: (site) => writeLlmsFull(ROOT, site.outDir, SIDEBAR),
    themeConfig: {
      logo: { src: "/logo-nav.png", alt: "kernable" },
      siteTitle: false,
      search: { provider: "local" },
      nav: [
        { text: "Start", link: "/start/", activeMatch: "^/start/" },
        { text: "Build", link: "/build/", activeMatch: "^/build/" },
        { text: "Run", link: "/run/", activeMatch: "^/run/" },
        { text: "Cloud", link: "/cloud/", activeMatch: "^/cloud/" },
        { text: "Reference", link: "/reference/", activeMatch: "^/reference/" },
        // Back to the website; VitePress marks it as external.
        { text: "kernable.com", link: "https://kernable.com/" },
      ],
      sidebar: SIDEBARS,
      outline: [2, 3],
    },
  }),
);
