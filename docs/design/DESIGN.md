# DESIGN.md — Visual and interaction foundations v0.1

Independent concept, not a reproduction of Confluent's internal design system. Confluent-native packages and tokens are unverified. Use Carbon React and Carbon AI Chat as disclosed substitutes; public Confluent product references inform technical density and layout, not exact branding. No official logos or claim of affiliation.

## Foundation
React + TypeScript + Vite proposed; inspect existing project and package compatibility before installation. Use stable compatible package versions, lockfile, and official components, not cloned Carbon. Use Carbon Gray 10 workspace and Gray 100 header; white content layers through supported theme nesting. Keep default Carbon interactive color and typography; no global CSS overrides that break components. tokens.json defines local semantic aliases, not an official token export. Resolve aliases against actual installed CSS variables and test computed contrast. Use IBM Plex as provided by Carbon (with fallback), compact technical text 14px, metadata 12px, page title 24–28px; use Carbon type styles where applicable. No custom marketing-style gradients or AI glow. Reserve accent for interactive/selected states. Status uses icon + text, not hue alone. Warning yellow is not body text.

## Layout
Desktop-first, target 1440px. Header 48px, left navigation 224px (collapsible), main flexible with min-width:0, assistant 360px default, resizable where practical. Main page padding 24px, spacing 8/16/24; use Carbon grid and spacing. Below 1200 collapse navigation; below 1024 assistant becomes non-overlapping drawer or dedicated view. At narrow widths stack evidence and comparison, maintain usable keyboard navigation; tables may scroll within labeled containers. Do not create inaccessible tiny controls. Provide skip link and landmarks.

## Investigation anatomy
Breadcrumb + title/status + separate connection, capture and as-of job labels; metric row observed/expected/discrepancy with same evidence revision; summary with provenance and limitations; Evidence / Impact / Resolution tabs; selected record inspector and timeline synchronization; assistant context chip. Preserve table/filter selection on tab switches where feasible. On new relevant evidence, show non-modal update banner, do not steal focus or overwrite user-entered SQL. Pin the selected revision across inspector, metrics and assistant. Show an explicit action to load a newer capture. Potential impacts dashed/labelled, observed impacts solid/labelled.

## Accessibility
WCAG 2.2 AA target, not a certification. Verify contrast, focus visibility and not obscured, keyboard-only flow, screen-reader names and landmarks, dialog focus trap/restore, appropriate status announcements (polite for updates, assertive only urgent), reduced motion, 200% zoom, error labels, data table headers, and graph/chart textual alternatives. Avoid announcing every incoming event; summarize material changes. Use native controls and Carbon patterns first. Storybook test variants and accessibility checks; manually test critical paths.

## Sources
https://www.carbondesignsystem.com/building-blocks/foundations/themes/overview
https://www.carbondesignsystem.com/building-blocks/foundations/themes/code
https://chat.carbondesignsystem.com/tag/latest/docs/documents/Using_with_React.html
https://chat.carbondesignsystem.com/tag/latest/docs/documents/UI_customization.html
https://docs.confluent.io/cloud/current/ai/streaming-agents/manage-agents-console.html
