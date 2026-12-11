import { useEffect, useRef, useState } from "react";
import {
  getHealth,
  getMarketMonitorHealth,
  getSeasonalSummary,
  type Health,
  type MarketMonitorHealth,
  type SeasonalServiceSummary,
} from "../api/client";
import Workspace from "../features/mfi-drafter/Workspace";
import EditorProof from "../features/mfi-drafter/EditorProof";
import PriceBulletinWorkspace from "../features/price-bulletin/PriceBulletinWorkspace";
import SeasonalWorkspace from "../features/seasonal-outlook/SeasonalWorkspace";
import HubPage from "./HubPage";
import OnboardingPage from "./OnboardingPage";
import GuidePage from "./GuidePage";
import { usePathname } from "./router";

export function resolveRoute(fullPath: string) {
  const pathname = fullPath.split("?")[0] || "/";
  if (pathname === "/") return { kind: "hub" as const };
  if (pathname === "/onboarding") return { kind: "onboarding" as const };
  if (pathname === "/guide") return { kind: "guide" as const };
  if (pathname === "/proof") return { kind: "proof" as const };
  if (
    pathname === "/mfi" ||
    pathname.startsWith("/mfi/sessions/") ||
    pathname.startsWith("/sessions/")
  ) {
    return { kind: "mfi" as const, isSession: pathname.includes("/sessions/") };
  }
  if (
    pathname === "/price-bulletin" ||
    pathname.startsWith("/price-bulletin/sessions/")
  ) {
    const match = /^\/price-bulletin\/sessions\/([^/?#]+)/.exec(pathname);
    return {
      kind: "price-bulletin" as const,
      sessionIdFromPath: match?.[1] ?? null,
    };
  }
  if (
    pathname === "/seasonal-outlook" ||
    pathname.startsWith("/seasonal-outlook/sessions/") ||
    pathname.startsWith("/seasonal-outlook/runs/")
  ) {
    const match = /^\/seasonal-outlook\/(?:sessions|runs)\/([^/?#]+)/.exec(
      pathname,
    );
    return {
      kind: "seasonal-outlook" as const,
      sessionIdFromPath: match?.[1] ?? null,
    };
  }
  return { kind: "hub" as const };
}

export default function App() {
  const [fullPath, rawNavigate] = usePathname();
  const route = resolveRoute(fullPath);
  const dirtySessionRef = useRef(false);

  function navigate(to: string) {
    if (
      to !== fullPath &&
      dirtySessionRef.current &&
      !window.confirm(
        "You have unsaved changes in this section. Leave without saving?",
      )
    ) {
      return;
    }
    dirtySessionRef.current = false;
    rawNavigate(to);
  }

  const [mfiHealth, setMfiHealth] = useState<Health | null>(null);
  const [mfiConnection, setMfiConnection] = useState("Connecting to backend…");
  const [mfiCapabilities, setMfiCapabilities] = useState("");
  const [mfiError, setMfiError] = useState("");

  const [mmHealth, setMmHealth] = useState<MarketMonitorHealth | null>(null);
  const [mmError, setMmError] = useState("");

  const [seasonalInfo, setSeasonalInfo] =
    useState<SeasonalServiceSummary | null>(null);
  const [seasonalError, setSeasonalError] = useState("");

  useEffect(() => {
    const controller = new AbortController();
    getHealth(controller.signal)
      .then((health) => {
        setMfiHealth(health);
        setMfiError("");
        setMfiConnection(`Backend connected · ${health.runtime_mode} mode`);
        setMfiCapabilities(
          health.frozen_evidence_available
            ? "Frozen evidence · sequential drafting · analyst review"
            : health.durable_persistence_available
              ? "Durable storage available · analytical preparation API"
              : "Editor proof available",
        );
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) {
          setMfiError(String(error));
          setMfiConnection(`Connection failed: ${String(error)}`);
        }
      });

    return () => controller.abort();
  }, []);

  useEffect(() => {
    if (route.kind !== "hub") return;
    const controller = new AbortController();

    getMarketMonitorHealth(controller.signal)
      .then((h) => {
        setMmHealth(h);
        setMmError("");
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) setMmError(String(error));
      });

    getSeasonalSummary(controller.signal)
      .then((info) => {
        setSeasonalInfo(info);
        setSeasonalError("");
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) setSeasonalError(String(error));
      });

    return () => controller.abort();
  }, [route.kind]);

  const headerMeta = (() => {
    switch (route.kind) {
      case "mfi":
      case "proof":
        return {
          eyebrow: "MARKET FUNCTIONALITY INDEX",
          title: "MFI Drafter 2.0",
          subtitle:
            "Prepare the evidence. Review each section. Confirm the exact wording.",
        };
      case "price-bulletin":
        return {
          eyebrow: "MARKET MONITOR · HUMAN IN THE LOOP",
          title: "Price Bulletin Drafter",
          subtitle:
            "Configure food baskets, validate reportable scope, review each section sequentially, and export verified bulletins.",
        };
      case "seasonal-outlook":
        return {
          eyebrow: "CLIMATE & FOOD SECURITY · HUMAN IN THE LOOP",
          title: "Seasonal Outlook Drafter",
          subtitle:
            "Upload forecast maps, refine and confirm extracted map evidence, edit report prose with inline signal citations, and export deliverables.",
        };
      case "onboarding":
        return {
          eyebrow: "WFP VAM · ALPHA WORKSPACE",
          title: "Tester Onboarding",
          subtitle:
            "Guidelines for analyst evaluation, actionable bug reporting, and support contacts.",
        };
      case "guide":
        return {
          eyebrow: "WFP VAM · DOCUMENTATION",
          title: "How to Use the Tools",
          subtitle:
            "Step-by-step instructions and input requirements for all three VAM LLM report drafters.",
        };
      default:
        return {
          eyebrow: "WFP VAM · REPORT DRAFTING WORKSPACE",
          title: "VAM LLM Unified Drafters",
          subtitle:
            "Analytical report drafting for Market Price Bulletins, Market Functionality Index assessments, and Seasonal Outlooks.",
        };
    }
  })();

  return (
    <main>
      <div className="shell-topbar">
        <a
          href="/"
          className="shell-brand"
          onClick={(e) => {
            e.preventDefault();
            navigate("/");
          }}
        >
          VAM LLM Workspace
        </a>
        <nav className="shell-nav" aria-label="Global service navigation">
          {[
            { href: "/", label: "Hub", active: route.kind === "hub" },
            {
              href: "/price-bulletin",
              label: "Price Bulletin",
              active: route.kind === "price-bulletin",
            },
            {
              href: "/mfi",
              label: "MFI Drafter 2.0",
              active: route.kind === "mfi" || route.kind === "proof",
            },
            {
              href: "/seasonal-outlook",
              label: "Seasonal Outlook",
              active: route.kind === "seasonal-outlook",
            },
            {
              href: "/onboarding",
              label: "Onboarding",
              active: route.kind === "onboarding",
            },
            {
              href: "/guide",
              label: "How to Use",
              active: route.kind === "guide",
            },
          ].map((item) => (
            <a
              key={item.href}
              href={item.href}
              aria-current={item.active ? "page" : undefined}
              onClick={(e) => {
                e.preventDefault();
                navigate(item.href);
              }}
            >
              {item.label}
            </a>
          ))}
        </nav>
      </div>

      <header>
        <span className="eyebrow">{headerMeta.eyebrow}</span>
        <h1>{headerMeta.title}</h1>
        <p>{headerMeta.subtitle}</p>
      </header>

      <p role="status" className="connection">
        {mfiConnection}
      </p>
      {mfiCapabilities && (route.kind === "mfi" || route.kind === "hub") && (
        <p>{mfiCapabilities}</p>
      )}

      {(route.kind === "mfi" || route.kind === "proof") && (
        <nav className="app-navigation" aria-label="MFI workspace navigation">
          {route.kind === "mfi" && !route.isSession ? (
            <a
              href="/mfi"
              onClick={(e) => {
                e.preventDefault();
                navigate("/mfi");
              }}
            >
              Assessments
            </a>
          ) : (
            <a
              href="/mfi"
              className="button-link primary"
              title="Return to CSV upload. Saved sessions remain available."
            >
              Start a new report
            </a>
          )}
          <a
            href="/proof"
            onClick={(e) => {
              e.preventDefault();
              navigate("/proof");
            }}
          >
            Editor / DOCX proof
          </a>
        </nav>
      )}

      {route.kind === "price-bulletin" && route.sessionIdFromPath && (
        <nav
          className="app-navigation"
          aria-label="Price Bulletin workspace navigation"
        >
          <a
            href="/price-bulletin"
            className="button-link primary"
            title="Return to bulletin scope setup. Saved sessions remain available."
            onClick={(e) => {
              e.preventDefault();
              navigate("/price-bulletin");
            }}
          >
            Start a new bulletin
          </a>
        </nav>
      )}

      {route.kind === "seasonal-outlook" && route.sessionIdFromPath && (
        <nav
          className="app-navigation"
          aria-label="Seasonal Outlook workspace navigation"
        >
          <a
            href="/seasonal-outlook"
            className="button-link primary"
            title="Return to seasonal outlook setup. Saved sessions remain available."
            onClick={(e) => {
              e.preventDefault();
              navigate("/seasonal-outlook");
            }}
          >
            Start a new outlook
          </a>
        </nav>
      )}

      {route.kind === "hub" && (
        <HubPage
          mfiHealth={mfiHealth}
          mfiError={mfiError}
          mmHealth={mmHealth}
          mmError={mmError}
          seasonalInfo={seasonalInfo}
          seasonalError={seasonalError}
          onNavigate={navigate}
        />
      )}
      {route.kind === "onboarding" && <OnboardingPage onNavigate={navigate} />}
      {route.kind === "guide" && <GuidePage onNavigate={navigate} />}
      {route.kind === "proof" && <EditorProof />}
      {route.kind === "mfi" && (
        <Workspace
          key={fullPath.split("?")[0]}
          onDirtyChange={(dirty) => {
            dirtySessionRef.current = dirty;
          }}
        />
      )}
      {route.kind === "price-bulletin" && (
        <PriceBulletinWorkspace
          key={fullPath.split("?")[0]}
          sessionIdFromPath={route.sessionIdFromPath}
          onNavigate={navigate}
          onDirtyChange={(dirty) => {
            dirtySessionRef.current = dirty;
          }}
        />
      )}
      {route.kind === "seasonal-outlook" && (
        <SeasonalWorkspace
          key={fullPath.split("?")[0]}
          sessionIdFromPath={route.sessionIdFromPath}
          onNavigate={navigate}
          onDirtyChange={(dirty) => {
            dirtySessionRef.current = dirty;
          }}
        />
      )}
    </main>
  );
}
