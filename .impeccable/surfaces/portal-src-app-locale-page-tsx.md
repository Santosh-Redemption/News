---
version: 1
slug: "portal-src-app-locale-page-tsx"
primary_target: "portal/src/app/[locale]/page.tsx"
related_targets: ["portal/src/app/[locale]/cluster/[id]/page.tsx"]
---

# Surface Brief: Aparajeyo News Portal

- **Scope:** `portal/src/app/[locale]/page.tsx`, `portal/src/app/[locale]/cluster/[id]/page.tsx`, and shared shell/components (`PortalShell`, `LeftSidebar`, `TopUtilityBar`, `StoryRow`, `SourceTierBar`, `TrustScoreBadge`, `ViewOnMapButton`, `FeedFilterBar`, `LocalNewsWidget`, `TracebackWorkspace`, `AttributedSummary`, `ClaimEvidenceDrawer`, `EventEvolutionTimeline`, `WireAuditSection`).
- **Visitor Mode:** `read` (code-led)
- **Audience:** Daily Bangladeshi readers (`/bn` default, `/en` parity) and journalists, researchers, and civic monitors auditing cross-outlet reporting, verbatim provenance, and revision history.
- **Constraints:** Bilingual `bn` / `en`, Contract v2.1 API (`NewsPinDetail`, `ClusterTraceResponse`), strict `Asia/Dhaka` (`BST`) formatting and `buildMapDeepLink`, resilient API-offline/empty/404 states, and no article `image_url` photography.

## Direction contract

- **THESIS:** Dhaka Press Dossier & Archival Broadsheet — frames Bangladesh's bilingual news intelligence in deep Bengal forest-ink and warm newsprint with double-rule section openers and inked provenance stamps, refusing dark charcoal Ground-News card grids and synthetic SVG clipart.
- **OWN-WORLD:** Deep Bengal forest-ink navigation rail (`#0E2B23`), warm newsprint ground (`#F5F2EB`), archival paper plates (`#FCFBF8`), sharp `2px–6px` press radii, double-rule editorial headers (`2px` + `1px` ink rules), `Tiro Bangla` + `Bitter` editorial display, `Anek Bangla` + `Public Sans` reading column, `JetBrains Mono` BST datelines/P-codes, and Cobalt/Slate/Vermilion source-tier bars.
- **STORY:** Readers land on today's Bangladesh Edition dateline, scan the verified Lead Dispatch and Blindspot coverage gaps within seconds, filter by division/district/category/trust, and click into a calm 68ch reading column where every `[Outlet]` chip reveals its verbatim source quote, revision timeline, and wire-copy audit.
- **FIRST VIEWPORT:** Persistent `244px` forest-ink left rail (`APARAJEYO`, `BN/EN`, Live Map CTA, Search, Primary sections, Topics) + sticky warm-paper BST edition dateline bar + above-the-fold broadsheet 12-col grid (8-col Lead Dispatch with large serif headline first, summary lede, full-width source-tier spectrum, geographic/BST folio bar + 4 scannable rows underneath; 4-col right dossier rail with Daily Briefing digest and inked Blindspot Watch; zero eyebrows above headings).
- **FORM:** Dhaka Press Dossier & Archival Broadsheet (grounded candidate #1, user-selected Impeccable's Pick over Roll #7), `seed:ab3c2a46c99c069f`.
- **FINISH:** unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance.
