import { defineConfig } from "vite-plus";

const generatedPatterns = [
  "coverage",
  "dist",
  "node_modules",
  ".pnpm-store",
  "**/src/generated/**",
  // Changesets regenerates CHANGELOG.md on every release; leave it untouched
  // so the auto-generated "Version packages" PR passes fmt/lint checks.
  "**/CHANGELOG.md",
  "pnpm-lock.yaml",
  "*.tsbuildinfo",
  // Vendored read-only reference repositories (see AGENTS.md); they keep
  // their own formatting and lint rules.
  "repos/**",
];

export default defineConfig({
  fmt: {
    ignorePatterns: generatedPatterns,
    printWidth: 80,
    sortPackageJson: false,
  },
  lint: {
    ignorePatterns: generatedPatterns,
    plugins: ["eslint", "oxc", "typescript"],
    categories: {
      correctness: "warn",
      suspicious: "warn",
      perf: "warn",
    },
    rules: {
      "eslint/no-await-in-loop": "off",
      "eslint/no-shadow": "off",
      "eslint/no-underscore-dangle": "off",
      "eslint/preserve-caught-error": "off",
      "oxc/no-map-spread": "off",
      "typescript/no-extraneous-class": "off",
    },
    overrides: [
      {
        // The package root must run anywhere connect does — browsers and
        // edge runtimes included. Node-only code lives in the `GrpcNode*`
        // modules, exported from the `/node` entry.
        files: ["packages/effect-grpc/src/**"],
        rules: {
          "eslint/no-restricted-globals": ["error", "Buffer", "process"],
          "eslint/no-restricted-imports": [
            "error",
            {
              patterns: [
                {
                  group: [
                    "node:*",
                    "@connectrpc/connect-node",
                    "**/GrpcNode*",
                    "**/node.js",
                  ],
                  message: "Node-only: keep it in a GrpcNode* module.",
                },
              ],
            },
          ],
        },
      },
      {
        files: [
          "packages/effect-grpc/src/GrpcNode*.ts",
          "packages/effect-grpc/src/node.ts",
        ],
        rules: {
          "eslint/no-restricted-globals": "off",
          "eslint/no-restricted-imports": "off",
        },
      },
    ],
    options: {
      typeAware: false,
      typeCheck: false,
    },
  },
});
