import { rsbuildConfig } from "@halo-dev/ui-plugin-bundler-kit/rsbuild";

// Halo 2.11+ 推荐 resources/ui（2.27 优先加载 ui，旧 console 目录仅作兼容）（HALO-108）
const OUT_DIR_PROD = "../src/main/resources/ui";
const OUT_DIR_DEV = "../build/resources/main/ui";

export default rsbuildConfig({
  rsbuild: ({ envMode }) => {
    const isProduction = envMode === "production";

    return {
      output: {
        distPath: {
          root: isProduction ? OUT_DIR_PROD : OUT_DIR_DEV,
        },
      },
    };
  },
});
