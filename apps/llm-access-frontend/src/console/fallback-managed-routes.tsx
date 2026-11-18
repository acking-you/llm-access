import { ArrowDown, ArrowUp, Plus, RefreshCw, Trash2 } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { gatewayApi } from "./gateway-api";
import { asArray, type JsonObject } from "./model";
import { Field, NumberField } from "./fallback-policy-fields";
import {
  managedProviderNames,
  managedUpstreamModel,
  newManagedRoute,
  previewManagedRoutes,
  type ManagedRoute,
  type ManagedRouting,
  type RouteNode,
  type RoutingStrategy,
} from "./fallback-graph";

type CatalogModel = Pick<ManagedRoute, "provider" | "model">;

export function ManagedRoutesFields({
  node,
  onChange,
}: {
  node: RouteNode;
  onChange: (patch: Partial<RouteNode>) => void;
}) {
  const [catalog, setCatalog] = useState<CatalogModel[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const controller = useRef<AbortController | null>(null);
  // Fetch only on operator demand. Switching nodes/unmounting invalidates an
  // in-flight discovery; it must never replace edited routing configuration.
  useEffect(() => () => controller.current?.abort(), []);
  const routing = node.managed_routing;
  const providers: ManagedRoute["provider"][] =
    node.provider_type === "cursor"
      ? ["grok", "cursor", "grok_bot"]
      : ["antigravity"];
  const discover = async () => {
    controller.current?.abort();
    const request = new AbortController();
    controller.current = request;
    setLoading(true);
    setError("");
    try {
      const result = await gatewayApi.request<JsonObject>(
        `/admin/llm-gateway/fallback-managed-models/${node.provider_type}`,
        { method: "POST", signal: request.signal },
      );
      if (!request.signal.aborted)
        setCatalog(asArray(result.models) as unknown as CatalogModel[]);
    } catch (cause) {
      if (!request.signal.aborted)
        setError(`模型目录加载失败，可手动输入模型：${String(cause)}`);
    } finally {
      if (!request.signal.aborted) setLoading(false);
    }
  };
  const update = (patch: Partial<ManagedRouting>) => {
    if (routing) onChange({ managed_routing: { ...routing, ...patch } });
  };
  const patchRoute = (id: string, patch: Partial<ManagedRoute>) => {
    if (routing)
      update({
        routes: routing.routes.map((route) =>
          route.id === id ? { ...route, ...patch } : route,
        ),
      });
  };
  const move = (index: number, direction: number) => {
    if (!routing) return;
    const routes = [...routing.routes];
    [routes[index], routes[index + direction]] = [
      routes[index + direction],
      routes[index],
    ];
    update({ routes });
  };
  return (
    <section className="fb-managed-routes" aria-label="节点内路由配置">
      <label className="fb-toggle">
        <input
          type="checkbox"
          checked={!!routing}
          onChange={(event) =>
            onChange({
              managed_routing: event.target.checked
                ? {
                    strategy: "weighted",
                    routes: providers.map(newManagedRoute),
                  }
                : null,
            })
          }
        />
        独立配置渠道与模型
      </label>
      <p className="fb-hint">
        先按请求模型决定是否进入节点，再选择这里的渠道与模型。每条路由只使用所选渠道的账号；后续节点仍接收原始请求模型。
      </p>
      {!routing ? (
        <p className="fb-preview-note">
          当前使用请求模型或「服务与模型」中的上游别名。
        </p>
      ) : (
        <>
          {node.models.some((rule) => rule.upstream_model !== null) && (
            <div className="fb-preview-note fb-warn-note">
              <span>独立路由使用下面的模型，需要先清空已有上游别名。</span>
              <button
                type="button"
                className="fb-outline-button"
                onClick={() =>
                  onChange({
                    models: node.models.map((rule) => ({
                      ...rule,
                      upstream_model: null,
                    })),
                  })
                }
              >
                清空上游别名
              </button>
            </div>
          )}
          <Field
            label="节点内选择策略"
            hint="失败时按同一策略尝试剩余候选；权重 0 或关闭的路由不会参与。"
          >
            <select
              aria-label="节点内选择策略"
              value={routing.strategy}
              onChange={(event) =>
                update({ strategy: event.target.value as RoutingStrategy })
              }
            >
              <option value="weighted">按权重分流</option>
              <option value="ordered">按列表顺序</option>
              <option value="round_robin">轮询</option>
            </select>
          </Field>
          <button
            type="button"
            className="fb-outline-button"
            disabled={loading}
            onClick={() => void discover()}
          >
            <RefreshCw size={14} />
            {loading ? "正在读取模型…" : "读取渠道模型目录"}
          </button>
          {error && (
            <p role="alert" className="fb-managed-error">
              {error}
            </p>
          )}
          <div className="fb-model-list">
            {previewManagedRoutes(routing).map((route, index) => (
              <div
                key={route.id}
                className={`fb-model-row ${!route.enabled ? "disabled" : ""}`}
              >
                <div className="fb-model-row-head">
                  <label>
                    <input
                      type="checkbox"
                      checked={route.enabled}
                      onChange={(event) =>
                        patchRoute(route.id, { enabled: event.target.checked })
                      }
                    />
                    启用路由 {index + 1}
                  </label>
                  <div className="fb-managed-actions">
                    <button
                      type="button"
                      aria-label={`上移路由 ${index + 1}`}
                      disabled={index === 0}
                      onClick={() => move(index, -1)}
                    >
                      <ArrowUp size={14} />
                    </button>
                    <button
                      type="button"
                      aria-label={`下移路由 ${index + 1}`}
                      disabled={index === routing.routes.length - 1}
                      onClick={() => move(index, 1)}
                    >
                      <ArrowDown size={14} />
                    </button>
                    <button
                      type="button"
                      aria-label={`删除路由 ${index + 1}`}
                      onClick={() =>
                        update({
                          routes: routing.routes.filter(
                            (item) => item.id !== route.id,
                          ),
                        })
                      }
                    >
                      <Trash2 size={14} />
                    </button>
                  </div>
                </div>
                <Field label={`渠道 ${index + 1}`}>
                  <select
                    aria-label={`渠道 ${index + 1}`}
                    value={route.provider}
                    onChange={(event) =>
                      patchRoute(route.id, {
                        provider: event.target
                          .value as ManagedRoute["provider"],
                        model: "",
                      })
                    }
                  >
                    {providers.map((provider) => (
                      <option key={provider} value={provider}>
                        {managedProviderNames[provider]}
                      </option>
                    ))}
                  </select>
                </Field>
                <Field
                  label={`路由模型 ${index + 1}`}
                  hint="输入模型名或从目录选择，渠道前缀会自动补齐。"
                >
                  <input
                    aria-label={`路由模型 ${index + 1}`}
                    list={`fb-catalog-${route.id}`}
                    value={route.model}
                    maxLength={200}
                    placeholder="选择或输入模型"
                    onChange={(event) =>
                      patchRoute(route.id, { model: event.target.value })
                    }
                  />
                  <datalist id={`fb-catalog-${route.id}`}>
                    {catalog
                      .filter((item) => item.provider === route.provider)
                      .map((item) => (
                        <option key={item.model} value={item.model} />
                      ))}
                  </datalist>
                </Field>
                <NumberField
                  label={`路由权重 ${index + 1}`}
                  value={route.weight}
                  onChange={(weight) =>
                    patchRoute(route.id, { weight: weight ?? 0 })
                  }
                />
                <small className="fb-managed-preview">
                  {route.model ? managedUpstreamModel(route) : "尚未选择模型"} ·{" "}
                  {routing.strategy === "ordered" ? "首次选择" : "节点内占比"}{" "}
                  {(route.share * 100).toFixed(1)}%
                </small>
              </div>
            ))}
          </div>
          <button
            type="button"
            className="fb-outline-button"
            disabled={routing.routes.length >= 8}
            onClick={() =>
              update({
                routes: [...routing.routes, newManagedRoute(providers[0])],
              })
            }
          >
            <Plus size={14} />
            添加节点内路由
          </button>
          <p className="fb-hint">
            此处占比以进入当前节点为前提，不影响外层节点权重。节点重试策略作用于每条候选路由，总耗时预算由整个节点共享。
          </p>
        </>
      )}
    </section>
  );
}
