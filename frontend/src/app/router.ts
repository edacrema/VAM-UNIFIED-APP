import { useEffect, useState } from "react";

export function usePathname(): [string, (to: string) => void] {
  const [pathname, setPathname] = useState(
    () => window.location.pathname + window.location.search,
  );

  useEffect(() => {
    const onPop = () =>
      setPathname(window.location.pathname + window.location.search);
    window.addEventListener("popstate", onPop);
    return () => window.removeEventListener("popstate", onPop);
  }, []);

  function navigate(to: string) {
    if (to === window.location.pathname + window.location.search) return;
    window.history.pushState({}, "", to);
    window.dispatchEvent(new PopStateEvent("popstate"));
    window.scrollTo({ top: 0, behavior: "instant" as ScrollBehavior });
  }

  return [pathname, navigate];
}
