import "./editorial-pages.css";
import { PageHeader } from "../components";
import { ModelCatalogSyncPanel } from "../model-catalog-sync";

export function CodexModelsPage() {
  return (
    <div className="console-page">
      <PageHeader
        eyebrow="CODEX CATALOG"
        title="Codex 模型目录"
        description="从上游 /models 同步模型目录，同步结果写入内置目录并注册路由。"
        meta={<span>/v1/models 与 Responses 路由使用同一份目录</span>}
      />
      <ModelCatalogSyncPanel provider="codex" />
    </div>
  );
}
