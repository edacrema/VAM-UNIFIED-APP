import { describe, expect, it } from "vitest";
import { renderToStaticMarkup } from "react-dom/server";
import { createElement } from "react";
import {
  formatPublicSourceDate,
  formatReferenceHeading,
  formatSourceCardMeta,
  hasSeeristSource,
  SEERIST_NON_SEAT_NOTICE,
} from "../src/shared-ui/sourceFormat";
import LiveOutputsPanel from "../src/shared-ui/LiveOutputsPanel";
import ReportBlocksViewer from "../src/shared-ui/ReportBlocksViewer";
import ReviewerWarningsBanner from "../src/shared-hitl/ReviewerWarningsBanner";

describe("source metadata formatting and sanitized UI components", () => {
  it("formats ReliefWeb as year (YYYY) and Seerist as full date (YYYY-MM-DD)", () => {
    expect(formatPublicSourceDate("reliefweb", "2025-12-28")).toBe("2025");
    expect(formatPublicSourceDate("seerist", "2026-01-18")).toBe("2026-01-18");

    expect(
      formatSourceCardMeta({
        provider: "reliefweb",
        source: "WFP, FAO",
        published_date: "2025-12-28",
      }),
    ).toBe("WFP, FAO · 2025");

    expect(
      formatSourceCardMeta({
        provider: "seerist",
        source: "Seerist / Control Risks",
        published_date: "2026-01-18",
      }),
    ).toBe("Seerist / Control Risks · 2026-01-18");

    expect(
      formatReferenceHeading({
        label: "S1",
        provider: "reliefweb",
        title: "South Sudan Market Bulletin",
        source: "WFP",
        published_date: "2025-12-28",
      }),
    ).toBe("[S1] South Sudan Market Bulletin — WFP (2025)");

    expect(
      formatReferenceHeading({
        label: "S2",
        provider: "seerist",
        title: "Corridor Security Assessment",
        source: "Seerist / Control Risks",
        published_date: "2026-01-18",
      }),
    ).toBe(
      "[S2] Corridor Security Assessment — Seerist / Control Risks (2026-01-18)",
    );
  });

  it("renders LiveOutputsPanel and ReportBlocksViewer without excerpts, downloads, or Source IDs", () => {
    const liveHtml = renderToStaticMarkup(
      createElement(LiveOutputsPanel, {
        enableDownloads: true,
        liveOutputs: {
          seerist: {
            kind: "documents",
            title: "Seerist Documents",
            status: "completed",
            count: 1,
            documents: [
              {
                source_id: "10000000-0000-4000-8000-000000000002",
                label: "S2",
                provider: "seerist",
                title: "Supply Route Assessment",
                source: "Seerist / Control Risks",
                published_date: "2026-01-18",
                url: "https://example.org/content/abc",
              },
            ],
          },
        },
      }),
    );
    expect(liveHtml).toContain("[S2] Supply Route Assessment");
    expect(liveHtml).toContain("Seerist / Control Risks · 2026-01-18");
    expect(liveHtml).toContain("Open source");
    expect(liveHtml).toContain("live-seerist-non-seat-notice");
    expect(liveHtml).toContain("named organizational seat");
    expect(liveHtml).not.toContain("Download TXT");
    expect(liveHtml).not.toContain("Download JSON");
    expect(liveHtml).not.toContain("10000000-0000-4000-8000-000000000002");

    const blocksHtml = renderToStaticMarkup(
      createElement(ReportBlocksViewer, {
        blocks: [
          {
            type: "references",
            references: [
              {
                source_id: "10000000-0000-4000-8000-000000000001",
                label: "S1",
                provider: "reliefweb",
                title: "Market Update",
                source: "WFP",
                published_date: "2025-11-04",
                url: "https://example.org/rw-1",
              },
            ],
          },
        ],
      }),
    );
    expect(blocksHtml).toContain("[S1] Market Update — WFP (2025)");
    expect(blocksHtml).toContain("https://example.org/rw-1");
    expect(blocksHtml).not.toContain("Source ID");
    expect(blocksHtml).not.toContain("10000000-0000-4000-8000-000000000001");
  });

  it("detects Seerist sources and renders non-blocking ReviewerWarningsBanner", () => {
    expect(hasSeeristSource([{ provider: "reliefweb" }])).toBe(false);
    expect(hasSeeristSource([{ provider: "seerist" }])).toBe(true);
    expect(SEERIST_NON_SEAT_NOTICE).toContain("Seerist seat-holder");

    const emptyBanner = renderToStaticMarkup(
      createElement(ReviewerWarningsBanner, { warnings: [] }),
    );
    expect(emptyBanner).toBe("");

    const bannerHtml = renderToStaticMarkup(
      createElement(ReviewerWarningsBanner, {
        warnings: [
          {
            code: "mfi_cbt_modality_recommendation",
            rule_id: "MFI-4.1",
            severity: "warning",
            message: "MFI reports are diagnostic-only.",
            excerpt: "unconditional cash transfers",
          },
        ],
      }),
    );
    expect(bannerHtml).toContain("reviewer-warnings-banner");
    expect(bannerHtml).toContain("Non-blocking");
    expect(bannerHtml).toContain("[MFI-4.1]");
    expect(bannerHtml).toContain("unconditional cash transfers");
  });
});
