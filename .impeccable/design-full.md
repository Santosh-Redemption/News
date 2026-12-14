---
name: Aparajeyo News Intelligence Portal
description: Bilingual Bangladesh news intelligence portal designed as an archival broadsheet and press dossier with deep Bengal forest-ink navigation and warm newsprint reading columns.
colors:
  brand-forest: "#0e2b23"
  brand-forest-accent: "#145340"
  brand-forest-tint: "#e6f0ec"
  newsprint-canvas: "#f5f2eb"
  archival-paper: "#fcfbf8"
  newsprint-subtle: "#ede8dc"
  newsprint-hover: "#f1ece0"
  rail-elevated: "#163b31"
  rail-hover: "#13332a"
  ink-primary: "#141816"
  ink-secondary: "#4a524d"
  ink-muted: "#5c655f"
  rail-ink-primary: "#f5f2eb"
  rail-ink-secondary: "#b7cec6"
  border-rule: "#d6cfc0"
  border-subtle: "#e5dfd2"
  border-strong: "#1d2420"
  rail-border: "#1f4a3e"
  tier-1: "#165b9e"
  tier-1-tint: "#e8f1fa"
  tier-1-ink: "#0f4377"
  tier-2: "#57615d"
  tier-2-tint: "#eaeceb"
  tier-2-ink: "#3b4440"
  tier-3: "#b93224"
  tier-3-tint: "#fcece9"
  tier-3-ink: "#8e2116"
  status-verified: "#0e6648"
  status-verified-tint: "#e6f4ee"
  status-verified-ink: "#0a4d36"
  tier-track: "#e3ddd0"
typography:
  display:
    fontFamily: "Bitter, Tiro Bangla, Georgia, Times New Roman, serif"
    fontSize: "2.125rem"
    fontWeight: 700
    lineHeight: 1.2
    letterSpacing: "-0.015em"
  headline:
    fontFamily: "Bitter, Tiro Bangla, Georgia, Times New Roman, serif"
    fontSize: "1.625rem"
    fontWeight: 700
    lineHeight: 1.25
    letterSpacing: "-0.01em"
  title:
    fontFamily: "Bitter, Tiro Bangla, Georgia, Times New Roman, serif"
    fontSize: "1.15625rem"
    fontWeight: 700
    lineHeight: 1.35
    letterSpacing: "0em"
  body:
    fontFamily: "Public Sans, Anek Bangla, system-ui, -apple-system, sans-serif"
    fontSize: "1rem"
    fontWeight: 400
    lineHeight: 1.75
    letterSpacing: "0em"
  label:
    fontFamily: "JetBrains Mono, ui-monospace, SFMono-Regular, Menlo, monospace"
    fontSize: "0.75rem"
    fontWeight: 600
    lineHeight: 1.4
    letterSpacing: "0.02em"
rounded:
  xs: "2px"
  sm: "4px"
  md: "6px"
spacing:
  xs: "4px"
  sm: "8px"
  md: "16px"
  lg: "24px"
  xl: "32px"
components:
  button-primary:
    backgroundColor: "{colors.brand-forest}"
    textColor: "{colors.rail-ink-primary}"
    rounded: "{rounded.sm}"
    padding: "8px 16px"
  button-primary-hover:
    backgroundColor: "{colors.brand-forest-accent}"
  button-outline:
    backgroundColor: "{colors.archival-paper}"
    textColor: "{colors.ink-primary}"
    rounded: "{rounded.sm}"
    padding: "6px 14px"
  chip-citation:
    backgroundColor: "{colors.tier-1-tint}"
    textColor: "{colors.tier-1-ink}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  chip-citation-active:
    backgroundColor: "{colors.brand-forest}"
    textColor: "{colors.rail-ink-primary}"
  plate-dossier:
    backgroundColor: "{colors.archival-paper}"
    textColor: "{colors.ink-primary}"
    rounded: "{rounded.xs}"
    padding: "28px"
  input-field:
    backgroundColor: "{colors.newsprint-canvas}"
    textColor: "{colors.ink-primary}"
    rounded: "{rounded.sm}"
    padding: "8px 12px"
---

# Design System: Aparajeyo News Intelligence Portal

## Overview

**Creative North Star: "Dhaka Press Dossier & Archival Broadsheet"**

Aparajeyo frames bilingual (`Bangla / English`) Bangladesh news intelligence in the material grammar of an investigative press dossier: a deep Bengal forest-ink navigation rail anchoring a sunlit warm newsprint canvas and crisp archival paper plates. Instead of treating clustered news as dark-mode SaaS cards or synthetic SVG thumbnails, the system lets real typography, source-tier ratios, and verbatim provenance carry the visual weight.

Every surface separates the **authoritative frame** (forest-ink rail, sticky BST edition bar, double-rule section openers, inked stamps) from the **calm reading column** (65–68ch prose measure, generous line height, clear hairline dividers). Readers can scan 30+ clustered incidents quickly on the homepage broadsheet, then step into a forensic Event Traceback workspace where clicking any `[Outlet]` citation isolates its verbatim source quote and revision trail.

**Key Characteristics:**
- Deep Bengal forest-ink persistent rail (`244px`) paired with warm stone newsprint ground and crisp archival paper surfaces.
- Bilingual typographic pairing matching `Tiro Bangla` + `Bitter` editorial serifs with `Anek Bangla` + `Public Sans` UI/reading sans and `JetBrains Mono` BST datelines.
- Broadsheet double-rule section openers (`2px` strong ink top rule + inner `1px` hairline) establishing clear editorial rhythm without card clutter.
- Semantic three-tier source spectrum (`Tier 1` Cobalt, `Tier 2` Slate, `Tier 3` Press Vermilion) paired with Emerald verification stamps and non-color labels.
- Heading-first hierarchy across every story row, blindspot card, and claim inspector, with zero decorative kickers or eyebrows above headings.

## Colors

The palette pairs restrained warm newsprint neutrals and deep Bengal forest-ink framing with high-contrast semantic signal colors reserved strictly for source tiers, verification states, and travel alerts.

### Primary
- **Bengal Forest Ink** (`#0e2b23`): Anchors the persistent left navigation rail, primary action buttons, active `[Outlet]` citation chips, and revision stamps.
- **Forest Ink Hover** (`#145340`): Hover state for forest-ink buttons and editorial headline links on warm paper, plus `:focus-visible` outlines.
- **Forest Tint** (`#e6f0ec`): Soft tinted container fill for geographic widget badges and hovered citation chips.

### Secondary
- **Tier 1 Record Cobalt** (`#165b9e`): Marks Tier 1 national/record outlets in `SourceTierBar` spectrums, accompanied by **Cobalt Tint** (`#e8f1fa`) and **Cobalt Ink** (`#0f4377`) for verified trust stamps and clickable `[Outlet]` chips.
- **Original Reporting Emerald** (`#0e6648`): Marks original reporting counts and positive trust-score deltas, paired with **Emerald Tint** (`#e6f4ee`) and **Emerald Ink** (`#0a4d36`) for high-contrast AA legibility.

### Tertiary
- **Press Vermilion** (`#b93224`): Marks Tier 3 local/online outlets, primary Blindspot borders, MapPin accents, and Travel Alerts, paired with **Vermilion Tint** (`#fcece9`) and **Vermilion Ink** (`#8e2116`) for alert badges and low-trust warnings.
- **Tier 2 Broadcast Slate** (`#57615d`): Marks Tier 2 broadcast/regional outlets, paired with **Slate Tint** (`#eaeceb`) and **Slate Ink** (`#3b4440`) for moderate trust stamps.

### Neutral
- **Warm Newsprint Canvas** (`#f5f2eb`): Primary page background across all routes (`color-scheme: light`).
- **Archival Paper** (`#fcfbf8`): Primary elevated plate background for Lead Dispatch, Story Dossier headers, Evidence Inspector, filter panels, and the sticky top dateline bar.
- **Newsprint Subtle** (`#ede8dc`) & **Newsprint Hover** (`#f1ece0`): Soft surface fills for verbatim `<blockquote>` boxes, inline category/precision stamps, and row hover washes.
- **Carbon Ink** (`#141816`), **Secondary Ink** (`#4a524d`), & **Muted Ink** (`#5c655f`): Reading-column text hierarchy exceeding WCAG AA (`>= 4.5:1`) on newsprint and archival paper.
- **Rail Ink Primary** (`#f5f2eb`) & **Rail Ink Secondary** (`#b7cec6`): Hue-tinted warm paper and sage-mist foregrounds inside the forest-ink navigation rail (never neutral gray).
- **Hairline Rule** (`#d6cfc0`), **Subtle Rule** (`#e5dfd2`), **Strong Broadsheet Rule** (`#1d2420`), & **Rail Border** (`#1f4a3e`): Structural dividers replacing shadows and nested boxes.

### Named Rules
**The Data-Carries-Color Rule.** Saturated cobalt, emerald, and vermilion appear strictly on source-tier data, verification scores, Blindspot indicators, and Travel Alerts; structural chrome stays strictly forest-ink and warm newsprint.
**The Hue-Tinted Rail Rule.** Secondary text inside the forest-ink rail uses sage-tinted `#b7cec6`, never neutral gray.

## Typography

**Display Font:** `Bitter` paired with `Tiro Bangla` (fallback: `Georgia, Times New Roman, serif`)
**Body Font:** `Public Sans` paired with `Anek Bangla` (fallback: `system-ui, -apple-system, sans-serif`)
**Label/Mono Font:** `JetBrains Mono` (fallback: `ui-monospace, SFMono-Regular, Menlo, monospace`)

**Character:** Authoritative print-press serifs handle both English and Bangla headlines with dignified ink weight, paired with an open, fatigue-free humanist sans reading column and crisp tabular monospace for BST timestamps and Bangladesh administrative P-codes.

### Hierarchy
- **Display** (`700`, `2rem–2.125rem` / `32px–34px`, `line-height: 1.2`, `letter-spacing: -0.015em`): Lead Dispatch `<h1>` and Story Detail dossier `<h1>`, always balanced (`text-balance`).
- **Headline** (`700`, `1.5rem–1.625rem` / `24px–26px`, `line-height: 1.25`): Category Spotlight section titles (`<h2>`) and spotlight lead stories.
- **Title** (`700`, `1.0625rem–1.15625rem` / `17px–18.5px`, `line-height: 1.35`): Broadsheet `StoryRow` headlines (`15px` in compact rail stacks) and section sub-headings.
- **Body** (`400`, `0.9375rem–1rem` / `15px–16px`, `line-height: 1.65–1.75`): Summary ledes and Attributed Intelligence Summary prose, constrained to `65ch–68ch` measure.
- **Label / Mono** (`500–600`, `0.6875rem–0.75rem` / `11px–12px`, `tabular-nums`): `Asia/Dhaka` (`BST`) datelines, ADM2/ADM3 P-codes, revision numbers, and source-tier percentages.

### Named Rules
**The Heading-First Rule.** Every story row, dispatch plate, blindspot card, and claim item opens directly with its headline or claim text; kickers or eyebrows above headings are banned.
**The Calm Column Rule.** Running summary and evidence prose never exceeds `68ch` (`max-w-[68ch]`) and renders on solid archival paper with zero background patterns.

## Layout

Desktop (`>= 1024px`) anchors a fixed `244px` left Bengal forest-ink rail beside a `1360px` max-width fluid main column topped by a `48px` sticky archival dateline bar. Mobile (`< 1024px`) collapses the rail into an accessible slide-over dialog drawer triggered from the sticky header.

- **Homepage Briefing (`/[locale]`):** Opens with an asymmetric 12-column broadsheet grid (`8` columns for the sharp-cornered Lead Dispatch plate + 4 hairline-divided `StoryRow` dispatches; `4` columns separated by a left hairline rule for `Daily Briefing`, `BLINDSPOT` Watch, and `Daily Local News`). Below the fold follow two dynamic Category Spotlights (6/6 split), one single horizontal `Live Map & Verification Watch` callout, and the `Latest News Stories` feed (`8` cols) paired with `Top News Stories` and `Explore Topics & Divisions` (`4` cols).
- **Story Detail & Traceback (`/[locale]/cluster/[id]`):** Centered `1024px` (`max-w-5xl`) editorial dossier flow with generous `40px` (`space-y-10`) vertical rhythm between the Story Dossier Header, Attributed Summary, 5/7 split Claim-Level Verbatim Evidence Inspector, Event Evolution Timeline, Wire-Duplicate Audit (`2`-column hairline ledger), and Multi-Day Story Thread.

## Elevation & Depth

Surfaces are **flat by default**; hierarchy comes from tonal contrast between warm newsprint (`#f5f2eb`) and archival paper (`#fcfbf8`), `1px` stone rules (`#d6cfc0`), and `2px` strong top ink rules (`#1d2420`) rather than drop shadows. Only the mobile navigation drawer casts a soft forest-tinted modal shadow (`0 12px 32px rgba(14, 43, 35, 0.28)`).

### Named Rules
**The Flat-Broadsheet Rule.** Static plates, story rows, and audit panels use zero box shadows; separation relies exclusively on paper-vs-newsprint contrast and crisp hairline rules.

## Shapes

Sharp, tactile press geometry throughout:
- **Sharp Press Corners (`0px`):** Major focal plates with a `2px` strong top ink accent border (Lead Dispatch plate, Story Detail Dossier header, Claim Evidence Inspector plate) use crisp `90°` corners so accent rules never clash with rounded radii.
- **Slight Press Radius (`4px`):** Standard interactive controls, buttons, inputs, filter containers, Blindspot cards, and revision entries.
- **Stamp Radius (`2px`):** Micro-stamps, Trust Score badges, `[Outlet]` citation chips, source-tier bars, and precision tags.

## Components

### Buttons
- **Shape:** Slight press radius (`4px`).
- **Primary:** Forest-ink fill (`#0e2b23`), warm paper label (`#f5f2eb`), `8px 16px` padding, bold `12px` type; transitions to `#145340` on hover.
- **Secondary / Outline:** Archival paper fill (`#fcfbf8`), `1px` border (`#d6cfc0`), carbon ink label (`#141816`), `6px 14px` padding; inverts to `#0e2b23` fill with `#f5f2eb` text on hover.
- **Rail Paper CTA:** Archival paper fill (`#fcfbf8`) inside the dark forest-ink rail with `#0e2b23` bold text for high-visibility `Open Live Map` entry.

### Chips & Stamps
- **Style:** Stamp radius (`2px`), `1px` semantic border, tinted fill (`--tier-*-tint` or `--status-verified-tint`) paired with dark matching ink (`--tier-*-ink` or `--status-verified-ink`) and `tabular-nums`.
- **State:** Clickable `[Outlet]` citation chips carry `aria-pressed`; selected state switches to solid forest-ink (`#0e2b23`) with inverted warm-paper tier tag (`T1`/`T2`/`T3`).

### Containers & Plates
- **Corner Style:** `0px` with `2px` top ink rule for primary dossier plates; `4px` with uniform `1px` border (`#d6cfc0`) for secondary containers (`FeedFilterBar`, `LocalNewsWidget`, `Blindspot` cards); hairline dividers (`border-b`) for `StoryRow` and audit lists.
- **Internal Padding:** `16px–20px` compact panels; `20px–28px` lead plates.

### Inputs / Fields
- **Style:** `4px` radius, `1px` stone border (`#d6cfc0`) on warm newsprint canvas (`#f5f2eb`) in main views, or `#1f4a3e` border on `#163b31` inside the forest-ink rail.
- **Focus:** Shifts border to `#145340` alongside a crisp `2px` `:focus-visible` outline (`outline-offset: 2px`).

### Navigation
- **Style:** Fixed `244px` forest-ink rail (`#0e2b23`) on desktop, `dialog` drawer on mobile (`Escape` to close). Active route marked via elevated `#163b31` fill + `1px` inset mist ring and `aria-current="page"`.

### Signature Components
- **Broadsheet Double-Rule Opener (`.broadsheet-section-rule`):** `2px` `#1d2420` top rule paired with an inset `3px` canvas gap and `1px` `#d6cfc0` inner hairline.
- **Source-Tier Spectrum (`SourceTierBar`):** Segmented horizontal bar (`80px × 8px` mini, `100% × 28px` hero with white percentage readouts, `100% × 10px` detailed) rendering Tier 3 Vermilion, Tier 2 Slate, and Tier 1 Cobalt proportions alongside Original Reporting and Wire Duplicate counts.

## Do's and Don'ts

### Do:
- **Do** place the headline or claim first inside every card, row, and inspector panel, keeping category, district, and `BST` timestamps underneath.
- **Do** preserve `max-w-[68ch]` measure and `1.75` line-height on attributed summaries and narrative prose for bilingual (`bn` / `en`) comfort.
- **Do** pair every color-encoded trust score, tier badge, and travel alert with explicit text or icons and `tabular-nums`.
- **Do** use sharp `0px` corners whenever a container carries a `2px` top accent rule (`border-t-2`).

### Don't:
- **Don't** add kickers, uppercase category eyebrows, or sequence numbers above headings.
- **Don't** render synthetic SVG illustrations, decorative grid-line backgrounds, or fake news photography placeholders.
- **Don't** place rounded corners on containers with thick single-side borders (`border-l-4` or `border-t-2` on `rounded-xl`).
- **Don't** nest bordered cards inside bordered cards; use hairline dividers (`#d6cfc0`) between sibling entries.
