import { defineConfig } from "vite";
import { devtools } from "@tanstack/devtools-vite";

import { tanstackStart } from "@tanstack/react-start/plugin/vite";

import viteReact from "@vitejs/plugin-react";
import { nitro } from "nitro/vite";
import stylex from "@stylexjs/unplugin";

const config = defineConfig({
  resolve: { tsconfigPaths: true },
  plugins: [
    devtools(),
    nitro({ rollupConfig: { external: [/^@sentry\//] } }),

    tanstackStart({ spa: { enabled: true } }),
    stylex.vite({ useCSSLayers: true }),
    viteReact(),
  ],
});

export default config;
