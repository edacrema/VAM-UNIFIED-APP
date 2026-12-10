const defaultBase =
  import.meta.env.VITE_API_BASE_URL || "http://127.0.0.1:8000";

export const mfiApiBase = import.meta.env.VITE_MFI_API_BASE_URL || defaultBase;

export const vamApiBase = import.meta.env.VITE_VAM_API_BASE_URL || defaultBase;

export const mbApiBase = import.meta.env.VITE_MB_API_BASE_URL || vamApiBase;
