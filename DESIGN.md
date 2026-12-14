---
name: Aparajeyo News Intelligence Portal
description: Bilingual Bangladesh news Intelligence portal designed as an archival broadsheet and press dossier with deep Bengal forest-ink navigation and warm newsprint reading columns.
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
  scope-intl: "#434d8a"
  scope-intl-tint: "#eceef8"
  scope-intl-ink: "#2c3466"
  scope-national: "#165b9e"
  scope-national-tint: "#e8f1fa"
  scope-national-ink: "#0f4377"
  scope-local: "#9a6523"
  scope-local-tint: "#f8f0e4"
  scope-local-ink: "#6e4512"
  corr-single: "#4a524d"
  corr-single-tint: "#eceee9"
  corr-single-ink: "#333a36"
  status-verified: "#0e6648"
  status-verified-tint: "#e6f4ee"
  status-verified-ink: "#0a4d36"
  scope-track: "#e3ddd0"
  alert-hazard: "#b93224"
  alert-hazard-tint: "#fcece9"
  alert-hazard-ink: "#8e2116"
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
    backgroundColor: "{colors.scope-national-tint}"
    textColor: "{colors.scope-national-ink}"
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

<!-- impeccable:design-map -->
Name: Aparajeyo News Intelligence Portal
Colors: primary: brand-forest #0e2b23; scope-intl #434d8a; scope-national #165b9e; scope-local #9a6523; corr-single #4a524d; alert-hazard #b93224; neutral: newsprint-canvas #f5f2eb; status-verified #0e6648
Fonts: Bitter (display, headline, title); Public Sans (body); JetBrains Mono (label)
Spacing: xs 4px, sm 8px, md 16px, lg 24px, xl 32px
Radius: xs 2px, sm 4px, md 6px
North Star: "Dhaka Press Dossier & Archival Broadsheet"
Rules:
- The Data-Carries-Color Rule. Saturated indigo, cobalt, ochre, and emerald appear strictly on outlet-scope bars, corroboration levels, and Local-Only Blindspot indicators, with vermilion reserved exclusively for official safety/travel alerts and crisis events (never local outlets or single-source badges); structural chrome stays strictly forest-ink and warm newsprint.
- The Hue-Tinted Rail Rule. Secondary text inside the forest-ink rail uses sage-tinted `#b7cec6`, never neutral gray.
- The Heading-First Rule. Every story row, dispatch plate, blindspot card, and claim item opens directly with its headline or claim text; kickers or eyebrows above headings are banned.
- The Calm Column Rule. Running summary and evidence prose never exceeds `68ch` (`max-w-[68ch]`) and renders on solid archival paper with zero background patterns.
- The Flat-Broadsheet Rule. Static plates, story rows, and audit panels use zero box shadows; separation relies exclusively on paper-vs-newsprint contrast and crisp hairline rules.
Don't:
- Don't add kickers, uppercase category eyebrows, or sequence numbers above headings.
- Don't render synthetic SVG illustrations, decorative grid-line backgrounds, or fake news photography placeholders.
- Don't place rounded corners on containers with thick single-side borders (`border-l-4` or `border-t-2` on `rounded-xl`).
- Don't nest bordered cards inside bordered cards; use hairline dividers (`#d6cfc0`) between sibling entries.
Do:
- Do place the headline or claim first inside every card, row, and inspector panel, keeping category, district, and `BST` timestamps underneath.
- Do preserve `max-w-[68ch]` measure and `1.75` line-height on attributed summaries and narrative prose for bilingual (`bn` / `en`) comfort.
- Do pair every color-encoded Corroboration Index, outlet-scope badge, and travel alert with explicit text or icons and `tabular-nums`.
- Do use sharp `0px` corners whenever a container carries a `2px` top accent rule (`border-t-2`).
Full: .impeccable/design-full.md (read a section when you need its detail)
